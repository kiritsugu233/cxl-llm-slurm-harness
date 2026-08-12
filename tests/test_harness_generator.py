from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from harness_generator import GeneratorError, main


class HarnessGeneratorTests(unittest.TestCase):
    def test_generates_project_specific_workspace_from_brief(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            project = Path(temporary) / "demo"
            project.mkdir()
            result = main(
                (
                    "init",
                    "--project-root",
                    str(project),
                    "--name",
                    "Tensor Replay",
                    "--brief",
                    "Replay tensor transfers and compare predicted latency.",
                    "--local-test",
                    "python3 -m unittest discover -s tests -v",
                    "--slurm-action",
                    "cpu-test=python3 -m unittest discover -s tests -v",
                    "--artifact-prefix",
                    "results",
                    "--action-timeout",
                    "600",
                )
            )
            self.assertEqual(result, 0)
            expected = {
                "AGENTS.md",
                ".harness/PROJECT.md",
                ".harness/WORKFLOW.md",
                ".harness/SLURM.md",
                ".harness/ACCEPTANCE.md",
                ".harness/SECURITY.md",
                ".harness/project.json",
                ".harness/cluster.example.json",
                ".harness/generated-manifest.json",
                ".harness/.gitignore",
                ".harness/bin/slurm_harness.py",
            }
            actual = {
                str(path.relative_to(project))
                for path in project.rglob("*")
                if path.is_file()
            }
            self.assertEqual(actual, expected)
            agents = (project / "AGENTS.md").read_text()
            self.assertIn("Agent 在本地", agents)
            self.assertIn("Tensor Replay", agents)
            self.assertIn("`cpu-test`", agents)
            spec = json.loads((project / ".harness" / "project.json").read_text())
            self.assertEqual(
                spec["commands"]["slurm_actions"]["cpu-test"]["argv"],
                ["python3", "-m", "unittest", "discover", "-s", "tests", "-v"],
            )
            self.assertEqual(spec["artifacts"]["allowed_prefixes"], ["results"])

    def test_detects_python_unittest_when_commands_are_omitted(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            project = Path(temporary)
            (project / "pyproject.toml").write_text("[project]\nname='demo'\n")
            (project / "tests").mkdir()
            result = main(
                (
                    "init",
                    "--project-root",
                    str(project),
                    "--name",
                    "Demo",
                    "--brief",
                    "A small Python project.",
                )
            )
            self.assertEqual(result, 0)
            spec = json.loads((project / ".harness" / "project.json").read_text())
            expected = ["python3", "-m", "unittest", "discover", "-s", "tests", "-v"]
            self.assertEqual(spec["commands"]["local_tests"], [expected])
            self.assertEqual(spec["commands"]["slurm_actions"]["test"]["argv"], expected)

    def test_requires_explicit_test_when_detection_is_not_possible(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = main(
                (
                    "init",
                    "--project-root",
                    temporary,
                    "--name",
                    "Unknown",
                    "--brief",
                    "No recognizable build files yet.",
                )
            )
            self.assertEqual(result, 2)
            self.assertFalse((Path(temporary) / "AGENTS.md").exists())

    def test_update_refuses_locally_modified_generated_file(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            arguments = (
                "init",
                "--project-root",
                temporary,
                "--name",
                "Demo",
                "--brief",
                "A demo.",
                "--local-test",
                "python3 -m unittest",
            )
            self.assertEqual(main(arguments), 0)
            project_doc = Path(temporary) / ".harness" / "PROJECT.md"
            project_doc.write_text(project_doc.read_text() + "\nuser edit\n")
            self.assertEqual(main((*arguments, "--update")), 2)

    def test_existing_agents_instructions_are_preserved(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            agents = root / "AGENTS.md"
            agents.write_text("# Existing rules\n\n- Keep this rule.\n")
            arguments = (
                "init",
                "--project-root",
                temporary,
                "--name",
                "Demo",
                "--brief",
                "A demo.",
                "--local-test",
                "python3 -m unittest",
            )
            self.assertEqual(main(arguments), 0)
            first = agents.read_text()
            self.assertIn("# Existing rules", first)
            self.assertIn("slurm-harness-generator:agents:start", first)
            agents.write_text(first.replace("# Existing rules", "# Existing project rules"))
            self.assertEqual(main((*arguments, "--update")), 0)
            updated = agents.read_text()
            self.assertIn("# Existing project rules", updated)
            self.assertEqual(updated.count("slurm-harness-generator:agents:start"), 1)

    def test_rejects_path_traversal_and_invalid_action_names(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = (
                "init",
                "--project-root",
                temporary,
                "--name",
                "Demo",
                "--brief",
                "A demo.",
                "--local-test",
                "python3 -m unittest",
            )
            self.assertEqual(main((*base, "--artifact-prefix", "../secret")), 2)
            self.assertEqual(
                main((*base, "--slurm-action", "BAD NAME=python3 -m unittest")),
                2,
            )
            self.assertEqual(main((*base, "--slug", "../unsafe")), 2)
            self.assertEqual(main((*base, "--branch=--upload-pack=bad")), 2)


if __name__ == "__main__":
    unittest.main()
