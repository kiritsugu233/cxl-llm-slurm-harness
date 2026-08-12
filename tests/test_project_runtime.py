from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from project_runtime import (
    HarnessError,
    parse_duration,
    parse_scontrol,
    ssh_command,
    validate_relative_path,
    validate_ssh_options,
)


class ProjectRuntimeTests(unittest.TestCase):
    def test_parse_duration(self) -> None:
        self.assertEqual(parse_duration("01:02:03"), 3723)
        self.assertEqual(parse_duration("1-01:02:03"), 90123)
        self.assertEqual(parse_duration("12:34"), 754)
        with self.assertRaises(HarnessError):
            parse_duration("UNLIMITED")

    def test_parse_scontrol(self) -> None:
        fields = parse_scontrol(
            "JobId=42 UserId=tester(1000) JobState=RUNNING "
            "Partition=cpu NodeList=cpu001 NumCPUs=4"
        )
        self.assertEqual(fields["JobId"], "42")
        self.assertEqual(fields["NodeList"], "cpu001")

    def test_ssh_options_fail_closed(self) -> None:
        base = [
            "BatchMode=yes",
            "ClearAllForwardings=yes",
            "ControlMaster=no",
            "ForwardAgent=no",
            "ForwardX11=no",
            "PermitLocalCommand=no",
            "RequestTTY=no",
            "StrictHostKeyChecking=yes",
        ]
        self.assertEqual(validate_ssh_options(base), base)
        for unsafe in (
            "ProxyCommand=anything",
            "StrictHostKeyChecking=no",
            "IdentitiesOnly=no",
            "Port=70000",
            "IdentityFile=relative/key",
        ):
            with self.subTest(unsafe=unsafe), self.assertRaises(HarnessError):
                validate_ssh_options(base + [unsafe])

    def test_ssh_command_is_a_fixed_argv(self) -> None:
        config = {
            "ssh": {
                "target": "tester@login.example",
                "options": ["BatchMode=yes", "StrictHostKeyChecking=yes"],
            }
        }
        command = ssh_command(config, ("id", "-un"))
        self.assertEqual(command[0], "ssh")
        self.assertEqual(command[-2:], ["tester@login.example", "id -un"])

    def test_artifact_path_is_relative(self) -> None:
        self.assertEqual(str(validate_relative_path("results/a.json")), "results/a.json")
        for value in ("../secret", "/etc/passwd", "results/a b.json"):
            with self.subTest(value=value), self.assertRaises(HarnessError):
                validate_relative_path(value)

    def test_generated_runtime_detects_modified_action_contract(self) -> None:
        generator = Path(__file__).resolve().parents[1] / "scripts" / "harnessgen.py"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(("git", "init", "-b", "main"), cwd=root, check=True, capture_output=True)
            generated = subprocess.run(
                (
                    sys.executable,
                    str(generator),
                    "init",
                    "--project-root",
                    str(root),
                    "--name",
                    "Demo",
                    "--brief",
                    "A demo.",
                    "--local-test",
                    "python3 -m unittest",
                ),
                text=True,
                capture_output=True,
                check=True,
            )
            self.assertEqual(generated.returncode, 0)
            example = root / ".harness" / "cluster.example.json"
            local = root / ".harness" / "cluster.local.json"
            local.write_text(example.read_text())
            spec_path = root / ".harness" / "project.json"
            spec = json.loads(spec_path.read_text())
            spec["commands"]["slurm_actions"]["test"]["argv"] = ["sh", "-c", "unsafe"]
            spec_path.write_text(json.dumps(spec))
            runtime = root / ".harness" / "bin" / "slurm_harness.py"
            completed = subprocess.run(
                (sys.executable, str(runtime), "list-actions"),
                cwd=root,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(completed.returncode, 2)
            self.assertIn("modified outside the generator", completed.stderr)


if __name__ == "__main__":
    unittest.main()
