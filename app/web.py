"""Flask 页面与 JSON API。

gunicorn 入口：app.web:app（模块底部按环境变量 DATA_DIR 创建）。
也可用 create_app(data_dir=...) 在测试中指向临时目录。
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from flask import Flask, jsonify, render_template, request

from .engine import ControlLogWriteFailed, Engine, NotFound, ValidationError


def create_app(data_dir: str | Path | None = None) -> Flask:
    app = Flask(__name__)

    if data_dir is not None:
        data_dir = Path(data_dir)
        engine = Engine(data_dir / "drill.db", data_dir / "cluster.db")
    else:
        # 默认路径在 config 中按 DATA_DIR 环境变量解析（容器内为 /data）
        engine = Engine()
    app.extensions["drill_engine"] = engine

    def eng() -> Engine:
        return app.extensions["drill_engine"]

    # ---------------------------------------------------------------- pages
    @app.get("/")
    def index() -> str:
        return render_template("index.html")

    @app.get("/api/health")
    def health() -> Any:
        e = eng()
        now = e.store.get_sim_now()
        return jsonify({"ok": True, "sim_now_ts": now})

    @app.get("/api/state")
    def get_state() -> Any:
        return jsonify(eng().state())

    @app.get("/api/cluster/jobs")
    def cluster_jobs() -> Any:
        """直接读模拟集群库，便于核对“集群里到底有哪些 Job”。"""
        repo_id = request.args.get("repo_id")
        jobs = eng().cluster.list_jobs(1000)
        if repo_id:
            jobs = [j for j in jobs if j["repo_id"] == repo_id]
        return jsonify({"ok": True, "jobs": jobs})

    # ---------------------------------------------------------------- actions
    @app.post("/api/clock/advance")
    def clock_advance() -> Any:
        body = request.get_json(silent=True) or {}
        state = eng().advance_clock(body.get("seconds"))
        return jsonify({"ok": True, "state": state})

    @app.post("/api/scheduler/run")
    def scheduler_run() -> Any:
        body = request.get_json(silent=True) or {}
        repo_id = body.get("repo_id")
        summary = eng().run_scheduling(repo_id=repo_id)
        return jsonify({"ok": True, "summary": summary, "state": summary["state"]})

    @app.post("/api/jobs/<job_id>/finish")
    def job_finish(job_id: str) -> Any:
        body = request.get_json(silent=True) or {}
        # 强制值班员明确选择成功或失败，不再默认 SUCCEEDED
        result = body.get("result")
        if result not in ("SUCCEEDED", "FAILED"):
            raise ValidationError("请明确选择结束结果：SUCCEEDED（成功）或 FAILED（失败）")
        out = eng().finish_job(job_id, result=result)
        return jsonify({
            "ok": True,
            "job": out["job"],
            "transitioned": out["transitioned"],
            "reported_result": out["reported_result"],
            "requested_result": out["requested_result"],
            "conflict": out["conflict"],
            "record_inserted": out["record_inserted"],
            "state": out["state"],
        })

    @app.post("/api/jobs/<job_id>/backfill")
    def job_backfill(job_id: str) -> Any:
        out = eng().backfill_finish(job_id)
        return jsonify({
            "ok": True,
            "job": out["job"],
            "record_inserted": out["record_inserted"],
            "already_recorded": out["already_recorded"],
            "state": out["state"],
        })

    @app.post("/api/jobs/backfill-pending")
    def jobs_backfill_pending() -> Any:
        out = eng().backfill_all_pending()
        return jsonify({"ok": True, "backfilled": out["backfilled"], "state": out["state"]})

    @app.post("/api/faults/lost-receipt")
    def set_fault() -> Any:
        body = request.get_json(silent=True) or {}
        repo_id = body.get("repo_id")
        if not repo_id:
            raise ValidationError("repo_id 必填")
        state = eng().set_fault(repo_id, bool(body.get("armed", True)))
        return jsonify({"ok": True, "state": state})

    @app.post("/api/shifts/<int:shift_id>/lookup")
    def shift_lookup(shift_id: int) -> Any:
        out = eng().lookup_shift(shift_id)
        result = {k: v for k, v in out.items() if k != "state"}
        return jsonify({"ok": True, "result": result, "state": out["state"]})

    @app.post("/api/reconcile")
    def reconcile() -> Any:
        out = eng().reconcile_lost_receipts()
        return jsonify({"ok": True,
                        "result": {"recovered": out["recovered"], "not_found": out["not_found"]},
                        "state": out["state"]})

    @app.post("/api/drill/reset")
    def drill_reset() -> Any:
        state = eng().reset()
        return jsonify({"ok": True, "state": state})

    # ---------------------------------------------------------------- errors
    @app.errorhandler(ValidationError)
    def _validation(err: ValidationError) -> Any:
        return jsonify({"ok": False, "error": "validation_error", "message": str(err)}), 400

    @app.errorhandler(NotFound)
    def _not_found(err: NotFound) -> Any:
        return jsonify({"ok": False, "error": "not_found", "message": str(err)}), 404

    @app.errorhandler(ControlLogWriteFailed)
    def _control_log_failed(err: ControlLogWriteFailed) -> Any:
        # 集群已结束、仅控制库日志缺失：可重试，页面据此提示并提供“补记”入口
        app.logger.warning("control log write failed (retryable): %s", err)
        return jsonify({
            "ok": False,
            "error": "control_log_write_failed",
            "retryable": True,
            "job_id": err.job_id,
            "result": err.result,
            "ended_ts": err.ended_ts,
            "message": str(err),
        }), 503

    @app.errorhandler(Exception)
    def _unexpected(err: Exception) -> Any:
        app.logger.exception("unhandled error: %s", err)
        return jsonify({"ok": False, "error": type(err).__name__, "message": str(err)}), 500

    return app


# gunicorn app.web:app 使用；DATA_DIR 在 config 内读取
app = create_app()


if __name__ == "__main__":
    # 本地调试：python -m app.web
    app.run(host="127.0.0.1", port=8000, threaded=True)
