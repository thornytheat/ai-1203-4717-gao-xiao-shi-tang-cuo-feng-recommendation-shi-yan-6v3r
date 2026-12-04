from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from campus_canteen_ab.canteen_exp_catalog import (
    CatalogError,
    ExperimentNotFoundError,
    ExperimentStatus,
    StaleVersionError,
)
from campus_canteen_ab.guardrail_disposition import (
    BatchVersionConflictError,
    DispositionBatchRequest,
    GuardrailDispositionError,
)
from campus_canteen_ab.queue_sla_monitor import QueueTelemetryEvent, StallCandidateScore
from campus_canteen_ab.salt_bucket_router import DiningRequest, InvalidRequestError
from campus_canteen_ab.slot_conflict_matrix import CycleDependencyError, SlotConflictError
from campus_canteen_ab.traffic_skew_auditor import SkewAuditError

from .pipeline import CanteenExperimentPipeline

ROUTE_DIRECTORY: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Service liveness and SQLite WAL status"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP endpoints"},
    {"method": "GET", "path": "/api/experiments", "summary": "List canteen experiments and bucket slices"},
    {"method": "GET", "path": "/api/experiments/revisions", "summary": "Query per-experiment before/after version revision trail"},
    {"method": "POST", "path": "/api/experiments/weights", "summary": "Optimistic-lock update of arm weights"},
    {"method": "POST", "path": "/api/route", "summary": "Route campus dining requests via orthogonal salted buckets"},
    {"method": "POST", "path": "/api/conflicts/audit", "summary": "Audit stall mutex conflict matrix and dependency DAG"},
    {"method": "POST", "path": "/api/srm/audit", "summary": "Run SRM chi-square audit and stable logit calibration"},
    {"method": "POST", "path": "/api/sla/evaluate", "summary": "Evaluate queue wait and cancel-rate SLA guardrails"},
    {"method": "POST", "path": "/api/stalls/rank", "summary": "Calibrate multi-channel stall scores with IPS debiasing"},
    {"method": "POST", "path": "/api/kill-switch/evaluate", "summary": "Evaluate guardrails and apply rollback kill-switch"},
    {"method": "POST", "path": "/api/guardrail/stall-evaluate", "summary": "Stall x meal-period verifiable queue evidence and local-stop/coordinated-rollback verdict"},
    {"method": "POST", "path": "/api/guardrail/adjudicate", "summary": "Adjudicate stall evidence and optionally apply the idempotent version-checked disposition batch"},
    {"method": "POST", "path": "/api/guardrail/disposition", "summary": "One-shot guardrail disposition (evaluate + apply)"},
    {"method": "POST", "path": "/api/guardrail/apply", "summary": "Apply a client-built idempotent disposition batch with whole-batch version guard"},
    {"method": "GET", "path": "/api/guardrail/actions", "summary": "Query guardrail disposition action history and before/after versions"},
    {"method": "GET", "path": "/api/guardrail/active", "summary": "List active meal-scoped stall blocks and coordinated rollback overrides"},
    {"method": "GET", "path": "/api/ledger/consistency", "summary": "Verify exposure ledger version and fallback invariants"},
    {"method": "POST", "path": "/api/ledger/export", "summary": "Atomically export exposure ledger snapshot JSON"},
]


class CanteenAbHttpServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: CanteenExperimentPipeline,
    ) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, CanteenAbRequestHandler)


class CanteenAbRequestHandler(BaseHTTPRequestHandler):
    server: CanteenAbHttpServer

    def log_message(self, format_str: str, *args: Any) -> None:
        return

    def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
        body = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = self.headers.get("Content-Length", "0")
        content_len = int(raw_len) if raw_len.isdigit() else 0
        if content_len <= 0:
            return {}
        raw_bytes = self.rfile.read(content_len)
        parsed = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise InvalidRequestError("JSON body must be an object")
        return parsed

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)
        try:
            if path == "/healthz":
                snapshot = self.server.pipeline.catalog.export_snapshot()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "campus_canteen_ab",
                        "experiments": len(snapshot.experiments),
                        "layers": len(snapshot.layers),
                        "catalog_digest": snapshot.catalog_digest,
                    },
                )
                return

            if path == "/routes":
                self._send_json(HTTPStatus.OK, {"routes": ROUTE_DIRECTORY})
                return

            if path == "/api/experiments":
                canteen_id = query.get("canteen_id", [None])[0]
                status_str = query.get("status", [None])[0]
                status_enum = ExperimentStatus(status_str) if status_str else None
                experiments = self.server.pipeline.catalog.list_experiments(
                    canteen_id=canteen_id, status=status_enum
                )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "count": len(experiments),
                        "experiments": [item.to_dict() for item in experiments],
                    },
                )
                return

            if path == "/api/experiments/revisions":
                exp_id = query.get("experiment_id", [""])[0]
                if not exp_id:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "query parameter experiment_id is required"},
                    )
                    return
                self._send_json(
                    HTTPStatus.OK,
                    self.server.pipeline.get_experiment_revisions(exp_id),
                )
                return

            if path.startswith("/api/experiments/") and path.endswith("/revisions"):
                exp_id = path[len("/api/experiments/") : -len("/revisions")]
                self._send_json(
                    HTTPStatus.OK,
                    self.server.pipeline.get_experiment_revisions(exp_id),
                )
                return

            if path in {"/api/guardrail/actions", "/api/guardrail/history"}:
                exp_id = query.get("experiment_id", [None])[0]
                meal_period = query.get("meal_period", [None])[0]
                idem_key = query.get("idempotency_key", [None])[0]
                actions = self.server.pipeline.list_guardrail_actions(
                    experiment_id=exp_id,
                    meal_period=meal_period,
                    idempotency_key=idem_key,
                )
                self._send_json(
                    HTTPStatus.OK,
                    {"count": len(actions), "actions": actions},
                )
                return

            if path == "/api/guardrail/active":
                canteen_id = query.get("canteen_id", [None])[0]
                meal_period = query.get("meal_period", [None])[0]
                overrides = self.server.pipeline.list_active_guardrail_overrides(
                    canteen_id=canteen_id, meal_period=meal_period
                )
                self._send_json(
                    HTTPStatus.OK,
                    {"count": len(overrides), "active_overrides": overrides},
                )
                return

            if path == "/api/ledger/consistency":
                exp_id = query.get("experiment_id", [""])[0]
                if not exp_id:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "query parameter experiment_id is required"},
                    )
                    return
                exp = self.server.pipeline.catalog.get_experiment(exp_id)
                report = self.server.pipeline.ledger.verify_consistency(exp)
                self._send_json(HTTPStatus.OK, report.to_dict())
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})
        except ExperimentNotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json_body()
            if path == "/api/experiments/weights":
                receipt = self.server.pipeline.catalog.update_experiment_weights(
                    experiment_id=str(body["experiment_id"]),
                    arm_weights={
                        str(key): float(val) for key, val in dict(body["arm_weights"]).items()
                    },
                    expected_version=int(body["expected_version"]),
                    actor=str(body.get("actor", "http_api")),
                    reason=str(body.get("reason", "api_weight_update")),
                    target_stalls=body.get("target_stalls"),
                )
                self._send_json(HTTPStatus.OK, receipt.to_dict())
                return

            if path == "/api/route":
                raw_reqs = body.get("requests")
                if raw_reqs is None:
                    raw_reqs = [body]
                requests = [DiningRequest.from_dict(item) for item in raw_reqs]
                result = self.server.pipeline.route_dining_batch(
                    requests=requests,
                    record_to_ledger=bool(body.get("record_to_ledger", True)),
                    rule_config=body.get("rule_config"),
                )
                self._send_json(HTTPStatus.OK, result)
                return

            if path == "/api/conflicts/audit":
                report = self.server.pipeline.audit_conflicts(rule_config=body.get("rule_config"))
                self._send_json(HTTPStatus.OK, report.to_dict())
                return

            if path == "/api/srm/audit":
                exp_id = str(body["experiment_id"])
                observed = body.get("observed_counts")
                srm_res = self.server.pipeline.audit_experiment_srm(
                    experiment_id=exp_id,
                    observed_counts={str(key): int(val) for key, val in observed.items()}
                    if isinstance(observed, dict)
                    else None,
                )
                response_payload = srm_res.to_dict()
                if isinstance(body.get("arm_logits"), dict):
                    response_payload["logit_calibration"] = (
                        self.server.pipeline.skew_auditor.calibrate_arm_logits(
                            {
                                str(key): float(val)
                                for key, val in dict(body["arm_logits"]).items()
                            }
                        ).to_dict()
                    )
                self._send_json(HTTPStatus.OK, response_payload)
                return

            if path == "/api/sla/evaluate":
                exp_id = str(body["experiment_id"])
                cutoff_ts = int(body["cutoff_ts"])
                events = [
                    QueueTelemetryEvent.from_dict(item) for item in body.get("events", [])
                ]
                sla_res = self.server.pipeline.evaluate_queue_sla(exp_id, events, cutoff_ts)
                self._send_json(HTTPStatus.OK, sla_res.to_dict())
                return

            if path == "/api/stalls/rank":
                candidates = [
                    StallCandidateScore.from_dict(item) for item in body.get("candidates", [])
                ]
                method = str(body.get("method", "zscore"))
                blocked = body.get("blocked_stalls")
                blocked_tuple = (
                    tuple(str(item) for item in blocked)
                    if isinstance(blocked, list)
                    else ()
                )
                if blocked_tuple:
                    payload = self.server.pipeline.rank_stalls_with_guardrail_basis(
                        candidates,
                        blocked_stalls=blocked_tuple,
                        method=method,
                        min_remaining_stalls=body.get("min_remaining_stalls"),
                    )
                    self._send_json(HTTPStatus.OK, payload)
                    return
                ranked = self.server.pipeline.rank_debiased_stalls(candidates, method=method)
                self._send_json(
                    HTTPStatus.OK,
                    {"method": method, "ranked_stalls": [item.to_dict() for item in ranked]},
                )
                return

            if path == "/api/kill-switch/evaluate":
                exp_id = str(body["experiment_id"])
                observed = body.get("observed_counts")
                raw_events = body.get("events")
                cutoff_ts = body.get("cutoff_ts")
                events = (
                    [QueueTelemetryEvent.from_dict(item) for item in raw_events]
                    if raw_events is not None
                    else None
                )
                cycle = self.server.pipeline.run_guardrail_cycle(
                    experiment_id=exp_id,
                    observed_counts={str(key): int(val) for key, val in observed.items()}
                    if isinstance(observed, dict)
                    else None,
                    telemetry_events=events,
                    cutoff_ts=int(cutoff_ts) if cutoff_ts is not None else None,
                    actor=str(body.get("actor", "http_guardrail")),
                )
                self._send_json(HTTPStatus.OK, cycle)
                return

            if path in {
                "/api/guardrail/stall-evaluate",
                "/api/guardrail/evaluate",
                "/api/guardrail/decide",
                "/api/stall-guardrail/evaluate",
            }:
                exp_id = str(body["experiment_id"])
                cutoff_ts = int(body["cutoff_ts"])
                meal_period = str(body.get("meal_period", "lunch"))
                events = [
                    QueueTelemetryEvent.from_dict(item) for item in body.get("events", [])
                ]
                meal_windows = body.get("meal_time_windows")
                meal_time_windows = (
                    {
                        str(key): (int(pair[0]), int(pair[1]))
                        for key, pair in dict(meal_windows).items()
                    }
                    if isinstance(meal_windows, dict)
                    else None
                )
                report = self.server.pipeline.evaluate_stall_guardrails(
                    exp_id,
                    events,
                    cutoff_ts,
                    meal_period,
                    meal_time_windows=meal_time_windows,
                    srm_status=body.get("srm_status"),
                )
                self._send_json(HTTPStatus.OK, report.to_dict())
                return

            if path in {
                "/api/guardrail/adjudicate",
                "/api/guardrail/disposition",
                "/api/guardrail/dispatch",
            }:
                exp_id = str(body["experiment_id"])
                cutoff_ts = int(body["cutoff_ts"])
                meal_period = str(body.get("meal_period", "lunch"))
                events = [
                    QueueTelemetryEvent.from_dict(item) for item in body.get("events", [])
                ]
                observed = body.get("observed_counts")
                outcome = self.server.pipeline.adjudicate_guardrail_disposition(
                    experiment_id=exp_id,
                    events=events,
                    cutoff_ts=cutoff_ts,
                    meal_period=meal_period,
                    idempotency_key=body.get("idempotency_key") or None,
                    actor=str(body.get("actor", "http_guardrail")),
                    apply=bool(body.get("apply", True)),
                    observed_counts={
                        str(key): int(val) for key, val in observed.items()
                    }
                    if isinstance(observed, dict)
                    else None,
                    include_linked=body.get("include_linked"),
                )
                status_code = HTTPStatus.OK
                if outcome.receipt is not None and outcome.receipt.status == "REJECTED_STALE":
                    status_code = HTTPStatus.CONFLICT
                self._send_json(status_code, outcome.to_dict())
                return

            if path in {"/api/guardrail/apply", "/api/guardrail/submit"}:
                request = DispositionBatchRequest.from_dict(body)
                receipt = self.server.pipeline.apply_guardrail_batch(request)
                self._send_json(HTTPStatus.OK, receipt.to_dict())
                return

            if path == "/api/ledger/export":
                receipt = self.server.pipeline.export_ledger_snapshot(
                    output_path=body.get("output_path"),
                    experiment_id=body.get("experiment_id"),
                )
                self._send_json(HTTPStatus.OK, receipt.to_dict())
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})
        except BatchVersionConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": str(exc),
                    "code": "BATCH_VERSION_CONFLICT",
                    "conflicts": [item.to_dict() for item in exc.conflicts],
                },
            )
        except StaleVersionError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": str(exc),
                    "code": "STALE_VERSION",
                    "expected_version": exc.expected_version,
                    "current_version": exc.current_version,
                },
            )
        except (SlotConflictError, CycleDependencyError) as exc:
            self._send_json(HTTPStatus.CONFLICT, {"error": str(exc)})
        except ExperimentNotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
        except (
            CatalogError,
            GuardrailDispositionError,
            InvalidRequestError,
            SkewAuditError,
            KeyError,
            ValueError,
            json.JSONDecodeError,
        ) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})


def create_http_server(
    host: str,
    port: int,
    pipeline: CanteenExperimentPipeline,
) -> CanteenAbHttpServer:
    pipeline.bootstrap()
    return CanteenAbHttpServer((host, port), pipeline)
