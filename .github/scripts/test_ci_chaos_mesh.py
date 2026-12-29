"""Exercise the network-chaos runner without a cluster or real fault injection."""
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


class ChaosMeshTests(unittest.TestCase):
    def scenario(self, name, mode):
        with tempfile.TemporaryDirectory() as folder:
            result = subprocess.run(["bash", "-c", r"""
                minikube() { exit 9; }
                helm() { exit 9; }
                mode=$2
                sleep() { :; }
                kubectl() {
                    echo "$*" >> "$SCRIPT_DIR/calls"
                    case "$*" in
                        *"rollout status deployment/chaos-controller-manager"*) return 1 ;;
                        "apply -f -") cat >> "$SCRIPT_DIR/calls" ;;
                        "get pod "*livenessProbe.timeoutSeconds*)
                            if [[ $mode == stale && $3 == "$CR_NAME-server-2" ]]; then
                                echo 1
                            else
                                echo 5
                            fi ;;
                        "get pod -l "*)
                            if [[ $mode == restart && -f "$SCRIPT_DIR/injected" ]]; then
                                printf '0\n1\n0\n'
                            else
                                printf '0\n0\n0\n'
                            fi ;;
                        "apply "*--dry-run=server*) return 0 ;;
                        "apply "*)
                            if [[ $mode == unavailable || ( $mode == transient && ! -f "$SCRIPT_DIR/tried" ) ]]; then
                                touch "$SCRIPT_DIR/tried"
                                echo 'failed calling webhook "vnetworkchaos.kb.io"' >&2
                                return 1
                            fi
                            if [[ $mode == rejected ]]; then echo 'denied the request' >&2; return 1; fi
                            touch "$SCRIPT_DIR/injected" ;;
                        "get --raw "*|*"--previous"*) return 1 ;;
                    esac
                }
                source tests/chaos_mesh/run_network_chaos.sh
                SCRIPT_DIR=$1
                if [[ $3 == default ]]; then
                    wp_create_cr
                elif [[ $3 == bringup ]]; then
                    wp_minikube_start() { :; }
                    preload_image() { :; }
                    wp_deploy_operator() { :; }
                    wp_build_wp_image() { :; }
                    wp_deploy_deps() { :; }
                    wp_wait_healthy() { :; }
                    wp_launch_client_pod() { :; }
                    wp_write_client_config() { :; }
                    install_chaos_mesh() { :; }
                    injection_smoke_check() { echo "smoke-check" >> "$SCRIPT_DIR/calls"; exit 0; }
                    main
                elif [[ $3 == smoke ]]; then
                    injection_smoke_check
                elif [[ $3 == blip ]]; then
                    run_blip server-minio-blip || exit 1
                else
                    run_steady client-server-delay || exit 1
                fi
            """, "bash", folder, mode, name], cwd=ROOT, capture_output=True, text=True, timeout=10)
            self.assertIn(result.returncode, (0, 1), result.stderr)
            calls = (Path(folder) / "calls").read_text().splitlines()
            return result.returncode, calls

    def test_liveness_timeout_is_scoped_to_chaos(self):
        rc, calls = self.scenario("default", "healthy")
        self.assertEqual(rc, 0)
        self.assertIn("kind: WoodpeckerCluster", calls)
        self.assertFalse(any("livenessProbeTimeoutSeconds" in c for c in calls))
        rc, calls = self.scenario("bringup", "healthy")
        self.assertEqual(rc, 0)
        self.assertIn("  livenessProbeTimeoutSeconds: 5", calls)
        self.assertIn("smoke-check", calls)

    def test_stale_liveness_timeout_on_last_server_stops_injection(self):
        rc, calls = self.scenario("bringup", "stale")
        self.assertEqual(rc, 1)
        self.assertNotIn("smoke-check", calls)

    def test_unavailable_controller_stops_smoke_check_before_injection(self):
        rc, calls = self.scenario("smoke", "unavailable")
        self.assertEqual(rc, 1)
        self.assertIn("rollout status deployment/chaos-controller-manager", calls[0])
        self.assertFalse(any(c.startswith("apply ") for c in calls))
        self.assertTrue(any("endpointslices" in c for c in calls))

    def test_admission_retries_only_webhook_unavailability(self):
        for mode, attempts, status in (("transient", 2, 0), ("unavailable", 4, 1), ("rejected", 1, 1)):
            with self.subTest(mode=mode):
                rc, calls = self.scenario("steady", mode)
                self.assertEqual(rc, status)
                self.assertEqual(sum(c.startswith("apply ") for c in calls), attempts)
                self.assertEqual(any("-phase verify" in c for c in calls), status == 0)

    def test_restart_fails_even_when_some_diagnostics_are_unavailable(self):
        rc, calls = self.scenario("steady", "restart")
        self.assertEqual(rc, 1)
        for command in ("proxy/stats/summary", "endpointslices", "containerStatuses", "--previous", "get events"):
            self.assertTrue(any(command in c for c in calls), command)

    def test_blip_checks_admission_before_six_timed_injections(self):
        rc, calls = self.scenario("blip", "healthy")
        self.assertEqual(rc, 0)
        applies = [c for c in calls if c.startswith("apply ")]
        self.assertIn("--dry-run=server", applies[0])
        self.assertEqual(len(applies), 7)
        self.assertTrue(any("-phase under-chaos" in c and "-window 60" in c for c in calls))
        rc, _ = self.scenario("blip", "rejected")
        self.assertEqual(rc, 1)
