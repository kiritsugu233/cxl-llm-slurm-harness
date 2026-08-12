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


RUN_INTEGRATION = os.environ.get("CXL_HARNESS_RUN_SSH_INTEGRATION") == "1"


@unittest.skipUnless(
    RUN_INTEGRATION,
    "set CXL_HARNESS_RUN_SSH_INTEGRATION=1 to start a loopback sshd",
)
class SSHLoopbackIntegrationTests(unittest.TestCase):
    def test_readonly_harness_over_real_ssh(self) -> None:
        required = ("ssh", "ssh-keygen", "ssh-keyscan", "sshd")
        missing = [name for name in required if shutil.which(name) is None]
        if missing:
            self.skipTest("missing OpenSSH executables: " + ", ".join(missing))
        sshd = shutil.which("sshd")
        assert sshd is not None

        repo_root = Path(__file__).resolve().parents[1]
        current_user = getpass.getuser()
        with tempfile.TemporaryDirectory(prefix="cxl-harness-loopback-") as temporary:
            root = Path(temporary)
            config_dir = root / "configs"
            bin_dir = root / "bin"
            config_dir.mkdir()
            bin_dir.mkdir()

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

            fake_scontrol = bin_dir / "scontrol"
            fake_scontrol.write_text(
                "#!/bin/sh\n"
                "test \"$*\" = \"show node -o\" || exit 64\n"
                "printf '%s\\n' \"NodeName=cpu001 Arch=x86_64 CPUTot=16 "
                "RealMemory=64000 FreeMem=60000 State=IDLE "
                "Partitions=cpu-test Gres=(null)\"\n"
                "printf '%s\\n' \"NodeName=arm001 Arch=aarch64 CPUTot=48 "
                "RealMemory=64000 FreeMem=60000 State=IDLE "
                "Partitions=arm-test Gres=(null)\"\n"
            )
            fake_scontrol.chmod(0o700)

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
                        "PermitRootLogin prohibit-password",
                        "StrictModes no",
                        f"AllowUsers {current_user}",
                        f"SetEnv PATH={bin_dir}:/usr/bin:/bin:/usr/sbin:/sbin",
                        "LogLevel VERBOSE",
                    )
                )
                + "\n"
            )
            self._run((sshd, "-t", "-f", str(sshd_config)))

            config_path = config_dir / "cluster.local.json"
            safe_root = root / "remote"
            config_path.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "activation": {"mode": "readonly-probe"},
                        "remote": {"safe_root": str(safe_root)},
                        "ssh": {
                            "target": f"{current_user}@127.0.0.1",
                            "options": [
                                "BatchMode=yes",
                                "ClearAllForwardings=yes",
                                "ConnectTimeout=5",
                                "ConnectionAttempts=1",
                                "ControlMaster=no",
                                "ForwardAgent=no",
                                "ForwardX11=no",
                                "IdentitiesOnly=yes",
                                f"IdentityFile={client_key}",
                                "PermitLocalCommand=no",
                                f"Port={port}",
                                "RequestTTY=no",
                                "ServerAliveInterval=5",
                                "ServerAliveCountMax=1",
                                "StrictHostKeyChecking=yes",
                                f"UserKnownHostsFile={known_hosts}",
                            ],
                        },
                        "slurm": {
                            "user": current_user,
                            "partition": "cpu-test",
                            "required_node": "cpu001",
                            "cpus_per_task": 1,
                        },
                        "repositories": {
                            "cxl": {
                                "local_path": str(repo_root),
                                "remote_path": str(safe_root / "cxl"),
                                "branch": "main",
                                "push_remote": "origin",
                                "fetch_url": "https://github.com/example/cxl.git",
                            },
                            "ocean": {
                                "local_path": str(repo_root),
                                "remote_path": str(safe_root / "ocean"),
                                "branch": "main",
                                "push_remote": "origin",
                                "fetch_url": "https://github.com/example/ocean.git",
                            },
                        },
                    },
                    indent=2,
                )
                + "\n"
            )

            with server_log.open("w+") as log_handle:
                server = subprocess.Popen(
                    (sshd, "-D", "-e", "-f", str(sshd_config)),
                    stdout=log_handle,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                try:
                    self._wait_for_host_key(port, known_hosts, server)
                    identity = self._harness(repo_root, config_path, "check-ssh")
                    self.assertEqual(identity["remote_user"], current_user)
                    self.assertEqual(identity["activation_mode"], "readonly-probe")

                    discovery = self._harness(repo_root, config_path, "discover-x86")
                    self.assertTrue(discovery["read_only"])
                    self.assertEqual(discovery["recommended"]["name"], "cpu001")
                    self.assertEqual(discovery["recommended"]["architecture"], "x86_64")

                    audit_files = sorted((root / "artifacts" / "cluster-harness").glob("*.json"))
                    self.assertEqual(len(audit_files), 2)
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
    def _run(command: tuple[str, ...]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(command, text=True, capture_output=True, check=True)

    @staticmethod
    def _unused_loopback_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            return int(listener.getsockname()[1])

    def _wait_for_host_key(self, port: int, known_hosts: Path, server: subprocess.Popen[str]) -> None:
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

    @staticmethod
    def _harness(repo_root: Path, config_path: Path, command: str) -> dict[str, object]:
        completed = subprocess.run(
            (
                sys.executable,
                str(repo_root / "scripts" / "cluster_harness.py"),
                "--config",
                str(config_path),
                command,
            ),
            text=True,
            capture_output=True,
            check=True,
        )
        return json.loads(completed.stdout)


if __name__ == "__main__":
    unittest.main()
