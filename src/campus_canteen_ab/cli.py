from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from campus_canteen_ab.queue_sla_monitor import QueueTelemetryEvent
from campus_canteen_ab.salt_bucket_router import DiningRequest

from .http_server import create_http_server
from .pipeline import CanteenExperimentPipeline
from .runtime_config import load_runtime_config


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="campus-canteen-ab",
        description="Campus canteen off-peak recommendation A-B experimentation and kill-switch CLI.",
    )
    parser.add_argument("--db", help="Path to SQLite WAL database file")
    parser.add_argument("--config-dir", help="Path to JSON configs directory")
    parser.add_argument("--export-dir", help="Path to atomic export output directory")

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("init", help="Initialize SQLite WAL catalog from configs")

    subparsers.add_parser("audit-conflicts", help="Audit stall mutex conflict matrix")

    route_cmd = subparsers.add_parser("route", help="Route a single campus dining request")
    route_cmd.add_argument("--request-id", required=True)
    route_cmd.add_argument("--student-id", required=True)
    route_cmd.add_argument("--canteen-id", required=True)
    route_cmd.add_argument("--meal-period", required=True)
    route_cmd.add_argument("--event-ts", type=int, required=True)
    route_cmd.add_argument("--stalls", default="", help="Comma-separated candidate stall IDs")

    srm_cmd = subparsers.add_parser("audit-srm", help="Run SRM chi-square audit for an experiment")
    srm_cmd.add_argument("--experiment-id", required=True)
    srm_cmd.add_argument(
        "--counts-json",
        help="Optional JSON object of arm->count; defaults to SQLite ledger counts",
    )

    sla_cmd = subparsers.add_parser("evaluate-sla", help="Evaluate queue wait and cancel SLA")
    sla_cmd.add_argument("--experiment-id", required=True)
    sla_cmd.add_argument("--events-file", required=True)
    sla_cmd.add_argument("--cutoff-ts", type=int, required=True)

    gd_eval_cmd = subparsers.add_parser(
        "guardrail-evaluate",
        help="Stall x meal-period verifiable evidence verdict (LOCAL_PUSH_STOP vs COORDINATED_ROLLBACK)",
    )
    gd_eval_cmd.add_argument("--experiment-id", required=True)
    gd_eval_cmd.add_argument("--events-file", required=True)
    gd_eval_cmd.add_argument("--cutoff-ts", type=int, required=True)
    gd_eval_cmd.add_argument("--meal-period", default="lunch")

    scenario_cmd = subparsers.add_parser(
        "run-scenario",
        help="Execute an end-to-end sample scenario JSON (routing, SRM, SLA, kill-switch, export)",
    )
    scenario_cmd.add_argument("--input", required=True, help="Path to scenario JSON file")

    export_cmd = subparsers.add_parser("export-ledger", help="Atomically export exposure ledger")
    export_cmd.add_argument("--experiment-id", help="Optional experiment filter")
    export_cmd.add_argument("--output", help="Optional output JSON path")

    history_cmd = subparsers.add_parser(
        "guardrail-history",
        help="Query experiment revision trail and meal-scoped guardrail action history",
    )
    history_cmd.add_argument("--experiment-id", required=True)
    history_cmd.add_argument("--meal-period", help="Optional meal period filter")

    serve_cmd = subparsers.add_parser("serve", help="Start stdlib ThreadingHTTPServer API")
    serve_cmd.add_argument("--host", default="0.0.0.0")
    serve_cmd.add_argument("--port", type=int, default=8000)

    return parser


def _emit_json(payload: dict) -> None:
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    runtime_cfg = load_runtime_config(
        db_path=args.db,
        config_dir=args.config_dir,
        export_dir=args.export_dir,
    )
    pipeline = CanteenExperimentPipeline(runtime_cfg)

    if args.command == "init":
        _emit_json(pipeline.bootstrap())
        return 0

    if args.command == "audit-conflicts":
        pipeline.bootstrap()
        _emit_json(pipeline.audit_conflicts().to_dict())
        return 0

    if args.command == "route":
        pipeline.bootstrap()
        stalls = tuple(item.strip() for item in args.stalls.split(",") if item.strip())
        req = DiningRequest(
            request_id=args.request_id,
            student_id=args.student_id,
            canteen_id=args.canteen_id,
            meal_period=args.meal_period,
            event_ts=args.event_ts,
            stall_candidates=stalls,
        )
        _emit_json(pipeline.route_dining_batch([req], record_to_ledger=True))
        return 0

    if args.command == "audit-srm":
        pipeline.bootstrap()
        observed = json.loads(args.counts_json) if args.counts_json else None
        _emit_json(pipeline.audit_experiment_srm(args.experiment_id, observed_counts=observed).to_dict())
        return 0

    if args.command == "evaluate-sla":
        pipeline.bootstrap()
        raw_payload = json.loads(Path(args.events_file).read_text(encoding="utf-8"))
        raw_events = (
            raw_payload.get("queue_telemetry_events", raw_payload)
            if isinstance(raw_payload, dict)
            else raw_payload
        )
        events = [QueueTelemetryEvent.from_dict(item) for item in raw_events]
        _emit_json(pipeline.evaluate_queue_sla(args.experiment_id, events, args.cutoff_ts).to_dict())
        return 0

    if args.command == "guardrail-evaluate":
        pipeline.bootstrap()
        raw_payload = json.loads(Path(args.events_file).read_text(encoding="utf-8"))
        if isinstance(raw_payload, dict):
            raw_events = raw_payload.get("events") or raw_payload.get("queue_telemetry_events", [])
        else:
            raw_events = raw_payload
        events = [QueueTelemetryEvent.from_dict(item) for item in raw_events]
        report = pipeline.evaluate_stall_guardrails(
            args.experiment_id, events, args.cutoff_ts, args.meal_period
        )
        _emit_json(report.to_dict())
        return 0

    if args.command == "run-scenario":
        _emit_json(pipeline.process_scenario_file(args.input))
        return 0

    if args.command == "export-ledger":
        pipeline.bootstrap()
        receipt = pipeline.export_ledger_snapshot(
            output_path=args.output,
            experiment_id=args.experiment_id,
        )
        _emit_json(receipt.to_dict())
        return 0

    if args.command == "guardrail-history":
        pipeline.bootstrap()
        history = pipeline.get_experiment_revisions(args.experiment_id)
        if getattr(args, "meal_period", None):
            history["guardrail_actions"] = [
                item
                for item in history["guardrail_actions"]
                if item["meal_period"] == args.meal_period
            ]
        _emit_json(history)
        return 0

    if args.command == "serve":
        server = create_http_server(args.host, args.port, pipeline)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
        return 0

    parser.error(f"Unsupported command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
