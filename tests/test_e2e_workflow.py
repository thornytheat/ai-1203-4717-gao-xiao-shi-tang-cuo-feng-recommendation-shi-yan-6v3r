from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from campus_canteen_ab.cli import main as cli_main
from campus_canteen_ab.http_server import create_http_server
from campus_canteen_ab.pipeline import CanteenExperimentPipeline
from campus_canteen_ab.runtime_config import load_runtime_config

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = PROJECT_ROOT / "sample_data"
CONFIG_DIR = PROJECT_ROOT / "configs"


class TestEndToEndWorkflow(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "e2e.sqlite3"
        self.export_dir = Path(self._tmp.name) / "exports"
        self.runtime_cfg = load_runtime_config(
            db_path=self.db_path,
            config_dir=CONFIG_DIR,
            export_dir=self.export_dir,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_e2e_healthy_lunch_peak_scenario(self) -> None:
        pipeline = CanteenExperimentPipeline(self.runtime_cfg)
        output = pipeline.process_scenario_file(SAMPLE_DIR / "lunch_peak_traffic.json")
        self.assertFalse(output["routing"]["has_hard_conflict"])
        self.assertEqual(output["guardrail_cycle"]["srm_audit"]["status_code"], "HEALTHY")
        self.assertEqual(output["guardrail_cycle"]["sla_guardrail"]["overall_status"], "HEALTHY")
        self.assertEqual(output["guardrail_cycle"]["kill_switch_decision"]["action"], "KEEP_RUNNING")
        self.assertEqual(output["debiased_ranking"][0]["stall_id"], "N1-03")
        self.assertTrue(Path(output["ledger_export"]["output_path"]).is_file())

    def test_e2e_queue_degradation_triggers_rollback_and_control_only_routing(self) -> None:
        pipeline = CanteenExperimentPipeline(self.runtime_cfg)
        output = pipeline.process_scenario_file(SAMPLE_DIR / "queue_degradation_burst.json")
        decision = output["guardrail_cycle"]["kill_switch_decision"]
        self.assertTrue(decision["triggered"])
        self.assertEqual(decision["action"], "TRIGGER_ROLLBACK")
        self.assertEqual(decision["new_version"], 2)
        self.assertEqual(output["guardrail_cycle"]["current_experiment_status"], "KILLED_FALLBACK_CONTROL")

        post_assignments = [
            item
            for item in output["post_kill_routing"]["routed"]["assignments"]
            if item["experiment_id"] == "exp_north_lunch_stagger_v1"
        ]
        self.assertGreaterEqual(len(post_assignments), 8)
        self.assertTrue(all(item["assigned_arm"] == "control" for item in post_assignments))
        self.assertTrue(output["post_kill_consistency"]["is_consistent"])
        self.assertEqual(output["post_kill_consistency"]["killed_non_control_violations"], 0)

    def test_e2e_dirty_data_handles_late_events_extreme_logits_and_empty_bucket(self) -> None:
        pipeline = CanteenExperimentPipeline(self.runtime_cfg)
        output = pipeline.process_scenario_file(SAMPLE_DIR / "dirty_out_of_order_events.json")
        wm = output["routing"]["routed"]["watermark_states"]["north_hall_1"]
        self.assertEqual(wm["late_accepted_count"], 2)
        self.assertEqual(wm["late_dropped_count"], 1)
        self.assertTrue(output["logit_calibration"]["all_finite"])
        self.assertEqual(output["alert_classifier_eval"]["status_code"], "EMPTY_POSITIVES")
        self.assertEqual(output["guardrail_cycle"]["srm_audit"]["status_code"], "EMPTY_BUCKET")
        self.assertEqual(output["guardrail_cycle"]["kill_switch_decision"]["action"], "TRIGGER_ROLLBACK")

    def test_e2e_cli_run_scenario_and_audit_conflicts(self) -> None:
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            code = cli_main(
                [
                    "--db", str(self.db_path),
                    "--config-dir", str(CONFIG_DIR),
                    "--export-dir", str(self.export_dir),
                    "run-scenario",
                    "--input", str(SAMPLE_DIR / "srm_skew_incident.json"),
                ]
            )
        self.assertEqual(code, 0)
        parsed = json.loads(buffer.getvalue())
        self.assertEqual(parsed["guardrail_cycle"]["srm_audit"]["status_code"], "SRM_CRITICAL")
        self.assertEqual(parsed["guardrail_cycle"]["kill_switch_decision"]["action"], "TRIGGER_ROLLBACK")

    def test_e2e_http_server_endpoints_and_stale_version_409(self) -> None:
        pipeline = CanteenExperimentPipeline(self.runtime_cfg)
        server = create_http_server("127.0.0.1", 0, pipeline)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{port}"
        try:
            with urllib.request.urlopen(f"{base_url}/healthz", timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")

            with urllib.request.urlopen(f"{base_url}/routes", timeout=5) as resp:
                routes = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(len(routes["routes"]), 10)

            req_body = json.dumps(
                {
                    "request_id": "http-req-1",
                    "student_id": "stu-http-001",
                    "canteen_id": "north_hall_1",
                    "meal_period": "lunch",
                    "event_ts": 1764736000,
                    "stall_candidates": ["N1-01", "N1-03"],
                }
            ).encode("utf-8")
            route_req = urllib.request.Request(
                f"{base_url}/api/route",
                data=req_body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(route_req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                routed = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(routed["routed"]["assignment_count"], 2)

            stale_body = json.dumps(
                {
                    "experiment_id": "exp_north_lunch_stagger_v1",
                    "arm_weights": {"control": 0.5, "stagger_eta_penalized": 0.25, "stagger_ips_balanced": 0.25},
                    "expected_version": 99,
                }
            ).encode("utf-8")
            stale_req = urllib.request.Request(
                f"{base_url}/api/experiments/weights",
                data=stale_body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as http_err:
                urllib.request.urlopen(stale_req, timeout=5)
            self.assertEqual(http_err.exception.code, 409)

            export_req = urllib.request.Request(
                f"{base_url}/api/ledger/export",
                data=b"{}",
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(export_req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                export_receipt = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(export_receipt["record_count"], 2)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
