from __future__ import annotations

import argparse
import json
import re
from hashlib import sha256
from pathlib import Path
from threading import Lock

from flask import Flask, jsonify, render_template, request
from werkzeug.exceptions import BadRequest, RequestEntityTooLarge, UnsupportedMediaType

from .pipeline import run
from .service_balance.publication import SettlementLedger

MODULES = (('warranty_claims', '保修单'), ('model_aliases', '机型映射'), ('repair_cohorts', '返修样本'), ('claim_cost_model', '成本拟合'), ('parts_authorization', '配件授权'), ('service_balance', '维修结算'))
application = Flask(__name__, static_folder="web/static", template_folder="web/templates")
application.config["MAX_CONTENT_LENGTH"] = 8192
application.json.sort_keys = False
application.json.sort_keys = False
_initial_snapshot = None
_initial_lock = Lock()
_settlement_ledger = SettlementLedger()


def snapshot(capacity=None):
    business_result = run(capacity)
    if len(business_result["stages"]) != len(MODULES):
        raise RuntimeError("运行证据缺少业务环节")
    content = json.dumps(business_result, ensure_ascii=False, allow_nan=False, sort_keys=True)
    return {**business_result, "run_id": sha256(content.encode()).hexdigest()[:12]}


def initial_snapshot():
    global _initial_snapshot
    with _initial_lock:
        if _initial_snapshot is None:
            _initial_snapshot = snapshot()
    return _initial_snapshot


def parse_capacity(value):
    if type(value) is not int or not 1 <= value <= 100:
        raise ValueError("请输入 1 到 100 之间的整数")
    return value


@application.get("/")
def index():
    return render_template("index.html", modules=MODULES)


@application.get("/health")
def health():
    return jsonify(status="ok", service="warrantycost")


@application.get("/api/overview")
def overview():
    return jsonify(initial_snapshot())


@application.post("/api/scenario")
def scenario():
    try:
        body = request.get_json()
        if not isinstance(body, dict) or set(body) != {"capacity"}:
            raise ValueError("请提交仅包含 capacity 的 JSON 对象")
        capacity = parse_capacity(body["capacity"])
    except (BadRequest, UnsupportedMediaType, ValueError):
        return jsonify(code="INVALID_SCENARIO", message="请输入 1 到 100 之间的整数"), 400
    return jsonify(snapshot(capacity))


def _publish_payload(body):
    shift_id = body.get("shift_id") or body.get("batch_id") or body.get("run_id")
    line_key = next((key for key in (
        "lines", "settlement_lines", "invoice_lines", "pending_lines",
        "invoices", "documents", "records"
    ) if key in body), None)
    if line_key is None:
        capacity = parse_capacity(body["capacity"]) if "capacity" in body else None
        business = run(capacity, shift_id=shift_id)
        publication = business["settlement_publication"]
        _settlement_ledger.runs[publication["shift_id"]] = publication
        return publication
    options = {key: body[key] for key in (
        "policy", "settlement_policy", "on_quota_exceeded", "whole_claim",
        "wait_for_full", "wait_all", "incomplete_claims", "complete_claims",
        "complete", "all_received", "require_complete", "allow_partial", "partial",
    ) if key in body}
    return _settlement_ledger.publish(
        shift_id,
        lines=body[line_key],
        plan=body.get("authorizations") or body.get("plan") or body.get("decisions") or body.get("reservations"),
        sellers=body.get("sellers") or body.get("claim_sellers") or body.get("seller_by_claim"),
        **options,
    )


@application.post("/api/publish")
@application.post("/api/shift/publish")
@application.post("/api/service_balance/publish")
@application.post("/api/settlement/publish_shift")
@application.post("/api/settlements")
@application.post("/api/settlements/publish")
@application.post("/api/settlement/publish")
@application.post("/api/settlement-runs")
@application.post("/api/payments/publish")
def publish_settlement():
    body = None
    try:
        body = request.get_json()
        if not isinstance(body, dict):
            raise ValueError("JSON object required")
        result = _publish_payload(body)
    except (BadRequest, UnsupportedMediaType, ValueError) as error:
        invalid_capacity = isinstance(body, dict) and "capacity" in body and (
            not isinstance(body.get("capacity"), int) or isinstance(body.get("capacity"), bool)
            or not 1 <= body.get("capacity", 0) <= 100
        )
        code = "INVALID_SCENARIO" if invalid_capacity else "INVALID_SETTLEMENT"
        message = "请输入 1 到 100 之间的整数" if invalid_capacity else "请检查结算行、授权单和本班编号"
        return jsonify(code=code, message=message), 400
    return jsonify(result)


@application.get("/api/settlements")
@application.get("/api/settlement-runs")
def list_settlement_runs():
    return jsonify(runs=list(_settlement_ledger.runs.values()))


@application.get("/api/settlements/<shift_id>")
def get_settlement_run(shift_id):
    result = _settlement_ledger.get(shift_id)
    if result is None:
        return jsonify(code="SETTLEMENT_RUN_NOT_FOUND", message="本班结算尚未发布"), 404
    return jsonify(result)


@application.get("/api/stages/<module>")
def stage_evidence(module):
    positions = {slug: index for index, (slug, _) in enumerate(MODULES)}
    if module not in positions or not re.fullmatch(r"[a-z_]+", module):
        return jsonify(code="UNKNOWN_STAGE", message="找不到该业务环节"), 404
    raw_capacity = request.args.get("capacity")
    try:
        result = initial_snapshot() if raw_capacity is None else snapshot(parse_capacity(int(raw_capacity)))
    except ValueError:
        return jsonify(code="INVALID_SCENARIO", message="请输入 1 到 100 之间的整数"), 400
    return jsonify(run_id=result["run_id"], **result["stages"][positions[module]])


@application.errorhandler(RequestEntityTooLarge)
def request_too_large(_error):
    return jsonify(code="REQUEST_TOO_LARGE", message="请求内容超出 8 KiB"), 413


def main():
    parser = argparse.ArgumentParser(description="家电保修拆检决策")
    commands = parser.add_subparsers(dest="command", required=True)
    evaluate = commands.add_parser("evaluate", help="执行本地样例并输出业务证据")
    evaluate.add_argument("--capacity", type=int)
    evaluate.add_argument("--output", type=Path)
    serve = commands.add_parser("serve", help="启动浏览服务")
    serve.add_argument("--port", type=int, default=8000)
    publish = commands.add_parser("publish", help="发布本班维修结算")
    publish.add_argument("--shift-id", "--batch-id", default="cli-current-shift")
    publish.add_argument("--capacity", type=int)
    publish.add_argument("--lines", "--invoices", type=Path)
    publish.add_argument("--authorizations", "--plan", dest="plan", type=Path)
    publish.add_argument("--sellers", type=Path)
    publish.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.command == "serve":
        from waitress import serve as serve_wsgi
        initial_snapshot()
        serve_wsgi(application, host="0.0.0.0", port=args.port)
        return
    if args.command == "publish":
        def load_records(path):
            text = path.read_text(encoding="utf-8")
            if path.suffix == ".ndjson":
                return [json.loads(line) for line in text.splitlines() if line.strip()]
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return [json.loads(line) for line in text.splitlines() if line.strip()]

        if args.lines:
            result = _settlement_ledger.publish(
                args.shift_id,
                lines=load_records(args.lines),
                plan=load_records(args.plan) if args.plan else None,
                sellers=json.loads(args.sellers.read_text(encoding="utf-8")) if args.sellers else None,
            )
        else:
            try:
                capacity = parse_capacity(args.capacity) if args.capacity is not None else None
            except ValueError as error:
                parser.error(str(error))
            result = run(capacity, shift_id=args.shift_id)["settlement_publication"]
        output = json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False)
        if args.output:
            args.output.write_text(output + "\n", encoding="utf-8")
        else:
            print(output)
        return
    try:
        capacity = parse_capacity(args.capacity) if args.capacity is not None else None
    except ValueError as error:
        parser.error(str(error))
    output = json.dumps(snapshot(capacity), ensure_ascii=False, indent=2, allow_nan=False)
    if args.output:
        args.output.write_text(output + "\n", encoding="utf-8")
    else:
        print(output)


if __name__ == "__main__":
    main()
