from __future__ import annotations

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cluster_harness import (
    ACTION_SPECS,
    Allocation,
    HarnessError,
    build_srun_command,
    load_config,
    parse_scontrol,
    parse_scontrol_nodes,
    parse_slurm_duration,
    parse_squeue,
    rank_x86_nodes,
    scp_command,
    select_allocation,
    ssh_command,
    validate_job_details,
    validate_collect_path,
    validate_remote_path,
    validate_safe_remote_root,
)


class ClusterHarnessTests(unittest.TestCase):
    def test_parse_and_select_unique_required_node(self) -> None:
        allocations = parse_squeue(
            "42|RUNNING|cpu001|interactive|00:10:00|22:50:00\n"
            "43|RUNNING|cpu002|other|00:01:00|00:29:00\n"
        )
        selected = select_allocation(allocations, required_node="cpu001")
        self.assertEqual(selected.job_id, "42")
        self.assertEqual(selected.remaining, "22:50:00")

    def test_multiple_matching_jobs_fail_closed(self) -> None:
        allocations = [
            Allocation("42", "RUNNING", "cpu001", "a", "00:01", "01:00:00"),
            Allocation("43", "RUNNING", "cpu001", "b", "00:01", "01:00:00"),
        ]
        with self.assertRaisesRegex(HarnessError, "multiple RUNNING allocations"):
            select_allocation(allocations, required_node="cpu001")
        selected = select_allocation(
            allocations,
            required_node="cpu001",
            requested_job_id="43",
        )
        self.assertEqual(selected.job_id, "43")

    def test_scontrol_identity_validation(self) -> None:
        fields = parse_scontrol(
            "JobId=42 JobName=interactive UserId=testuser(1000) JobState=RUNNING "
            "Partition=cpu-test NodeList=cpu001 NumCPUs=16"
        )
        validate_job_details(
            fields,
            expected_job_id="42",
            expected_user="testuser",
            expected_partition="cpu-test",
            expected_node="cpu001",
        )
        with self.assertRaisesRegex(HarnessError, "NodeList"):
            validate_job_details(
                fields,
                expected_job_id="42",
                expected_user="testuser",
                expected_partition="cpu-test",
                expected_node="cpu002",
            )

    def test_slurm_duration(self) -> None:
        self.assertEqual(parse_slurm_duration("01:02:03"), 3723)
        self.assertEqual(parse_slurm_duration("1-01:02:03"), 90123)
        self.assertEqual(parse_slurm_duration("12:34"), 754)
        with self.assertRaises(HarnessError):
            parse_slurm_duration("UNLIMITED")

    def test_remote_paths_are_scoped_to_user_home(self) -> None:
        safe_root = validate_safe_remote_root("/home/testuser")
        self.assertEqual(
            validate_remote_path("/home/testuser/cxl-llm-step1", safe_root),
            "/home/testuser/cxl-llm-step1",
        )
        for value in ("relative/path", "/home/other/repo", "/home/testuser/../other"):
            with self.subTest(value=value), self.assertRaises(HarnessError):
                validate_remote_path(value, safe_root)

    def test_config_and_commands_are_fixed_scope(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "configs").mkdir()
            (root / ".git").mkdir()
            ocean = root.parent / "ocean-test"
            ocean.mkdir(exist_ok=True)
            (ocean / ".git").mkdir(exist_ok=True)
            config_path = root / "configs" / "cluster.json"
            config_path.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "activation": {"mode": "active-existing-allocation"},
                        "remote": {"safe_root": "/home/testuser"},
                        "ssh": {
                            "target": "testuser@login.example",
                            "options": [
                                "BatchMode=yes",
                                "ClearAllForwardings=yes",
                                "ControlMaster=no",
                                "ForwardAgent=no",
                                "ForwardX11=no",
                                "PermitLocalCommand=no",
                                "RequestTTY=no",
                                "StrictHostKeyChecking=yes",
                            ],
                        },
                        "slurm": {
                            "user": "testuser",
                            "partition": "cpu-test",
                            "required_node": "cpu001",
                            "cpus_per_task": 16,
                        },
                        "repositories": {
                            "cxl": {
                                "local_path": ".",
                                "remote_path": "/home/testuser/cxl-llm-step1",
                                "branch": "main",
                                "push_remote": "origin",
                                "fetch_url": "https://github.com/example/cxl.git",
                            },
                            "ocean": {
                                "local_path": str(ocean),
                                "remote_path": "/home/testuser/ocean-cxlmemsim",
                                "branch": "topic",
                                "push_remote": "fork",
                                "fetch_url": "https://github.com/example/ocean.git",
                            },
                        },
                    }
                )
            )
            config = load_config(config_path)
        check = ssh_command(config, ("hostname",))
        self.assertEqual(check[0], "ssh")
        self.assertIn("BatchMode=yes", check)
        command = build_srun_command(
            config,
            job_id="42",
            action=ACTION_SPECS["smoke"],
        )
        rendered = " ".join(command)
        self.assertIn("--jobid=42", rendered)
        self.assertIn("--nodelist=cpu001", rendered)
        self.assertIn("scripts/slurm/10_smoke.sbatch", rendered)
        self.assertNotIn("sbatch ", rendered)
        self.assertNotIn("salloc", rendered)
        self.assertNotIn("scancel", rendered)

    def test_action_allowlist_excludes_submission_and_full_matrix(self) -> None:
        self.assertNotIn("salloc", ACTION_SPECS)
        self.assertNotIn("sbatch", ACTION_SPECS)
        self.assertNotIn("matrix", ACTION_SPECS)
        self.assertEqual(ACTION_SPECS["compute-probe"].max_seconds, 120)
        self.assertEqual(ACTION_SPECS["compute-probe"].repository_keys, ())
        self.assertIsNone(ACTION_SPECS["compute-probe"].working_repository)
        rendered = " ".join(ACTION_SPECS["compute-probe"].argv)
        self.assertNotIn("nvidia-smi", rendered)
        self.assertNotIn("git ", rendered)

    def test_collect_path_is_constrained(self) -> None:
        self.assertEqual(
            str(validate_collect_path("cxl", "runs/example/metrics.json")),
            "runs/example/metrics.json",
        )
        self.assertEqual(
            str(validate_collect_path("cxl", "manual-smoke.log")),
            "manual-smoke.log",
        )
        for value in (
            "../secret.txt",
            "/etc/passwd",
            "configs/platform.yaml",
            "runs/example/model.bin",
            "runs/name with spaces/log.txt",
        ):
            with self.subTest(value=value), self.assertRaises(HarnessError):
                validate_collect_path("cxl", value)

    def test_scp_uses_same_restrictive_ssh_options(self) -> None:
        config = load_config(
            Path(__file__).resolve().parents[1] / "configs" / "cluster.example.json"
        )
        command = scp_command(
            config,
            remote_path="/home/researcher/cxl-llm-step1/runs/a/metrics.json",
            local_path=Path("/tmp/metrics.json"),
        )
        rendered = " ".join(command)
        self.assertIn("ClearAllForwardings=yes", rendered)
        self.assertIn("ForwardAgent=no", rendered)
        self.assertIn("StrictHostKeyChecking=yes", rendered)

    def test_x86_node_discovery_prefers_idle_cpu_genoa(self) -> None:
        nodes = parse_scontrol_nodes(
            "NodeName=ai-l40s-00 Arch=x86_64 CPUTot=16 RealMemory=1 "
            "FreeMem=100 State=IDLE Partitions=ai-l40s Gres=gpu:l40s:1\n"
            "NodeName=genoa00 Arch=x86_64 CPUTot=192 RealMemory=1000 "
            "FreeMem=900 State=IDLE Partitions=genoa Gres=(null)\n"
            "NodeName=fx01 Arch=aarch64 CPUTot=48 RealMemory=1000 "
            "FreeMem=900 State=IDLE Partitions=fx700 Gres=(null)\n"
            "NodeName=genoa01 Arch=x86_64 CPUTot=192 RealMemory=1000 "
            "FreeMem=800 State=ALLOCATED Partitions=genoa Gres=(null)\n"
        )
        ranked = rank_x86_nodes(nodes)
        self.assertEqual([node.name for node in ranked], [
            "genoa00",
            "ai-l40s-00",
            "genoa01",
        ])

    def test_missing_activation_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "config.json"
            path.write_text(json.dumps({"schema_version": 1}))
            with self.assertRaisesRegex(HarnessError, "activation"):
                load_config(path)

    def test_ssh_proxy_command_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "configs").mkdir()
            config_path = root / "configs" / "cluster.json"
            config_path.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "activation": {"mode": "readonly-probe"},
                        "remote": {"safe_root": "/home/testuser"},
                        "ssh": {
                            "target": "testuser@login.example",
                            "options": [
                                "BatchMode=yes",
                                "ClearAllForwardings=yes",
                                "ControlMaster=no",
                                "ForwardAgent=no",
                                "ForwardX11=no",
                                "PermitLocalCommand=no",
                                "RequestTTY=no",
                                "StrictHostKeyChecking=yes",
                                "ProxyCommand=unsafe",
                            ],
                        },
                        "slurm": {
                            "user": "testuser",
                            "partition": "cpu-test",
                            "required_node": "cpu001",
                            "cpus_per_task": 1,
                        },
                        "repositories": {
                            "cxl": {
                                "local_path": ".",
                                "remote_path": "/home/testuser/cxl-llm-step1",
                                "branch": "main",
                                "push_remote": "origin",
                                "fetch_url": "https://github.com/example/cxl.git",
                            },
                            "ocean": {
                                "local_path": ".",
                                "remote_path": "/home/testuser/ocean-cxlmemsim",
                                "branch": "topic",
                                "push_remote": "fork",
                                "fetch_url": "https://github.com/example/ocean.git",
                            },
                        },
                    }
                )
            )
            with self.assertRaisesRegex(HarnessError, "not allowlisted"):
                load_config(config_path)

    def test_loopback_ssh_options_are_narrowly_validated(self) -> None:
        example = json.loads(
            (
                Path(__file__).resolve().parents[1]
                / "configs"
                / "cluster.example.json"
            ).read_text()
        )
        example["ssh"]["options"].extend(
            (
                "Port=22222",
                "IdentitiesOnly=yes",
                "IdentityFile=/tmp/cxl-harness/id_ed25519",
                "UserKnownHostsFile=/tmp/cxl-harness/known_hosts",
            )
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "configs").mkdir()
            path = root / "configs" / "cluster.json"
            path.write_text(json.dumps(example))
            loaded = load_config(path)
        self.assertIn("Port=22222", loaded["ssh"]["options"])

        safe_options = example["ssh"]["options"][:-4]
        for unsafe in (
            "Port=70000",
            "IdentitiesOnly=no",
            "IdentityFile=relative/key",
            "UserKnownHostsFile=/tmp/../etc/passwd",
        ):
            with self.subTest(unsafe=unsafe), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                (root / "configs").mkdir()
                unsafe_example = copy.deepcopy(example)
                unsafe_example["ssh"]["options"] = safe_options + [unsafe]
                path = root / "configs" / "cluster.json"
                path.write_text(json.dumps(unsafe_example))
                with self.assertRaises(HarnessError):
                    load_config(path)


if __name__ == "__main__":
    unittest.main()
