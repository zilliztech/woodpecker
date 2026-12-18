"""Run the CI image helpers with scripted registry and build failures."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


class ImageTests(unittest.TestCase):
    def run_docker(self, args, error, failures):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            for name, script in {
                "docker": """
                    echo "$*" >> "$TEST_DIR/calls"
                    if [ "$(wc -l < "$TEST_DIR/calls")" -le "$FAILURES" ]; then
                        echo "$ERROR" >&2
                        exit 42
                    fi
                """,
                "sleep": 'echo "$1" >> "$TEST_DIR/waits"',
            }.items():
                (path / name).write_text("#!/bin/sh\n" + script)
                (path / name).chmod(0o755)
            (path / "waits").touch()
            result = subprocess.run(
                ["bash", "build/ci_docker.sh", *args], cwd=ROOT, capture_output=True, text=True, timeout=10,
                env=dict(os.environ, PATH=folder + os.pathsep + os.environ["PATH"],
                         TEST_DIR=folder, ERROR=error, FAILURES=str(failures)))
            calls = (path / "calls").read_text().splitlines()
            waits = (path / "waits").read_text().splitlines()
            self.assertEqual(calls, [" ".join(args)] * (1 + len(waits)))
            self.assertIn(error, result.stdout + result.stderr)
            return result.returncode, waits

    def test_transient_registry_failures_recover(self):
        for args, error in (
            (["compose", "-f", "compose.yaml", "pull"], "failed to fetch oauth token: 504 Gateway Timeout"),
            (["pull", "jaeger"], "connection reset by peer"),
            (["build", "."], "failed to resolve source metadata for ubuntu: 500 Internal Server Error"),
        ):
            with self.subTest(args=args):
                self.assertEqual(self.run_docker(args, error, 2), (0, ["10", "20"]))

    def test_persistent_token_failure_keeps_exit_status(self):
        error = "failed to fetch oauth token: https://auth.docker.io/token: 401 Unauthorized"
        self.assertEqual(self.run_docker(["build", "."], error, 4), (42, ["10", "20", "40"]))

    def test_bad_image_or_checksum_is_not_retried(self):
        self.assertEqual(self.run_docker(["pull", "unknown"], "manifest unknown", 1), (42, []))
        self.assertEqual(self.run_docker(["build", "."], "RUN curl --max-time 60\n/tini: FAILED", 1), (42, []))

    def test_operator_stops_at_the_original_build_error(self):
        result = subprocess.run(["bash", "-c", """
            source deployments/operator/test/lib.sh
            make() { echo 'binary build failed' >&2; return 1; }
            docker() { echo 'unexpected docker invocation' >&2; }
            minikube() { echo 'unexpected minikube invocation' >&2; }
            wp_build_wp_image
        """], cwd=ROOT, text=True, capture_output=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("binary build failed", result.stderr)
        self.assertNotIn("unexpected", result.stderr)
