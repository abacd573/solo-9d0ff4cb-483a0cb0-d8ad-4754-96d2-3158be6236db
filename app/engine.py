"""调度演练核心：班次状态机 + 时钟推进 + 集群交互 + 回执查回。

班次状态：WAITING -> CREATED / SKIPPED（库内三态，页面对应等待/已建/跳过）。
关键规则：
1. 班次每 600s 一班，补建窗口 180s；now >= due+180 即“满 3 分钟”，跳过。
2. 窗口内若同备份库集群侧已有 RUNNING Job（通常是前一班），本班保持 WAITING，
   等下一次触发；前班结束后、窗口未满时触发即可补建。
3. 每班一个幂等键；集群侧 UNIQUE + 同库 RUNNING 部分唯一索引兜底并发。
4. 所有判定在控制库 BEGIN IMMEDIATE 事务中重读模拟时钟后做出，
   实际创建时间/占用以集群创建事务为准。
5. 丢回执只影响“回执”，集群 Job 已提交；任何时候都可按幂等键查回。
"""
from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any

from .cluster import ClusterDB, ReceiptLost, RepoOccupied
from .config import (
    ANCHOR_TS,
    CLUSTER_DB_PATH,
    CONTROL_DB_PATH,
    LOOKAHEAD_SEC,
    MAKEUP_WINDOW_SEC,
    SHIFT_INTERVAL_SEC,
)
from .store import Store


class NotFound(Exception):
    pass


class ValidationError(Exception):
    pass


class ControlLogWriteFailed(Exception):
    """集群侧 Job 已结束并提交，但控制库结束日志写入失败。

    集群的结果与模拟结束时间已是真相，控制库这条日志可以在任意时候补记
    （刷新页面/重启后仍可从网页重试），因此本异常被标记为“可重试”。
    """

    def __init__(self, job_id: str, result: str, ended_ts: int):
        super().__init__(
            f"Job {job_id} 已在集群结束为 {result}（模拟结束时间 {ended_ts}），"
            "但控制库结束日志写入失败，可在控制库恢复后重试补记"
        )
        self.job_id = job_id
        self.result = result
        self.ended_ts = ended_ts


SKIP_REASON_TEXT = {
    "WINDOW_EXPIRED": "超过 3 分钟补建窗口，且无运行中占用",
    "BUSY_TIMEOUT": "前一班 Job 一直运行，等满 3 分钟仍未结束，跳过本班",
    "LOST_RECEIPT_EXPIRED": "创建回执丢失，补跑窗口也已到期；可向集群查回原 Job",
}

JOB_SOURCE_TEXT = {
    "RECEIPT": "正常回执",
    "IDEMPOTENT_RETRY": "窗口内幂等重试返回原 Job",
    "LOOKUP": "按幂等键从集群查回",
}


class Engine:
    def __init__(
        self,
        control_path: str | Path = CONTROL_DB_PATH,
        cluster_path: str | Path = CLUSTER_DB_PATH,
    ):
        self.store = Store(control_path)
        self.cluster = ClusterDB(cluster_path)
        self.store.init_schema()
        self.cluster.init_schema()
        self._ensure_all_shifts()
        self._backfill_legacy_finished_jobs()

    # ------------------------------------------------------------------ utils
    def _ensure_shifts_locked(
        self, conn: sqlite3.Connection, now_ts: int
    ) -> int:
        """生成从锚点到 now+LOOKAHEAD 的全部班次（幂等）。返回新插入数量。"""
        target = int(now_ts) + LOOKAHEAD_SEC
        k_max = max(0, (target - ANCHOR_TS) // SHIFT_INTERVAL_SEC)
        repos = [r["id"] for r in conn.execute("SELECT id FROM repositories").fetchall()]
        inserted = 0
        for repo_id in repos:
            for k in range(k_max + 1):
                due_ts = ANCHOR_TS + k * SHIFT_INTERVAL_SEC
                idem = f"backup-verify:{repo_id}:{due_ts}"
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO shifts
                        (repo_id, seq, due_ts, deadline_ts, idem_key, status)
                    VALUES (?, ?, ?, ?, ?, 'WAITING')
                    """,
                    (repo_id, k + 1, due_ts, due_ts + MAKEUP_WINDOW_SEC, idem),
                )
                inserted += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        return inserted

    def _ensure_all_shifts(self) -> None:
        now = self.store.get_sim_now()
        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._ensure_shifts_locked(conn, now)
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # ------------------------------------------------------------- clock/fault
    def advance_clock(self, seconds: int) -> dict[str, Any]:
        try:
            seconds = int(seconds)
        except (TypeError, ValueError):
            raise ValidationError("seconds 必须是整数")
        if seconds <= 0:
            raise ValidationError("只能向前推进正整数秒")
        if seconds > 24 * 3600:
            raise ValidationError("单次最多推进 86400 秒")

        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT value FROM meta WHERE key='sim_now_ts'"
            ).fetchone()
            now = int(row["value"])
            new_now = now + seconds
            conn.execute(
                "UPDATE meta SET value=? WHERE key='sim_now_ts'", (str(new_now),)
            )
            self._ensure_shifts_locked(conn, new_now)
            self.store.add_event(
                conn,
                sim_ts=new_now,
                level="info",
                message=f"值班员推进模拟时钟 +{seconds}s（{seconds // 60} 分 {seconds % 60} 秒）",
            )
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return self.state()

    def set_fault(self, repo_id: str, armed: bool) -> dict[str, Any]:
        repos = {r["id"]: r for r in self.store.list_repos()}
        if repo_id not in repos:
            raise NotFound(f"未知备份库 {repo_id}")
        self.cluster.arm_lost_receipt(repo_id, bool(armed))

        now = self.store.get_sim_now()
        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            if armed:
                self.store.add_event(
                    conn,
                    sim_ts=now,
                    level="warn",
                    repo_id=repo_id,
                    message="已布置一次性故障：该库下一次 Job 在集群创建成功后丢失回执（仅一次）",
                )
            else:
                self.store.add_event(
                    conn,
                    sim_ts=now,
                    level="info",
                    repo_id=repo_id,
                    message="已取消“丢回执”故障布置",
                )
            conn.execute("COMMIT")
        finally:
            conn.close()
        return self.state()

    # ------------------------------------------------------------- scheduling
    def run_scheduling(self, repo_id: str | None = None) -> dict[str, Any]:
        """执行一轮调度。并发调用由控制库 BEGIN IMMEDIATE 串行化。"""
        summary: dict[str, Any] = {
            "created": [],
            "blocked": [],
            "skipped": [],
            "receipt_lost": [],
            "errors": [],
            "repo_id": repo_id,
        }
        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")

            # 实际判定前在写事务内重读时钟（推进时钟也需要同一把写锁）
            now = int(
                conn.execute(
                    "SELECT value FROM meta WHERE key='sim_now_ts'"
                ).fetchone()["value"]
            )
            self._ensure_shifts_locked(conn, now)

            sql = (
                "SELECT * FROM shifts WHERE status='WAITING' AND due_ts <= ? "
            )
            params: list[Any] = [now]
            if repo_id:
                sql += "AND repo_id = ? "
                params.append(repo_id)
            sql += "ORDER BY repo_id ASC, due_ts ASC, id ASC"
            shifts = conn.execute(sql, params).fetchall()

            for row in shifts:
                s = {k: row[k] for k in row.keys()}
                sid = s["id"]
                rid = s["repo_id"]
                idem = s["idem_key"]

                # 1) 满 3 分钟窗口 -> 跳过（保留丢回执标记，事后仍可查回）
                if now >= s["deadline_ts"]:
                    if s["pending_lost_receipt"]:
                        reason = "LOST_RECEIPT_EXPIRED"
                    else:
                        occupied = self.cluster.find_running(rid)
                        reason = "BUSY_TIMEOUT" if occupied else "WINDOW_EXPIRED"
                    conn.execute(
                        "UPDATE shifts SET status='SKIPPED', skip_reason=?, "
                        "blocked_by_job_id=NULL, updated_real_at=datetime('now') "
                        "WHERE id=? AND status='WAITING'",
                        (reason, sid),
                    )
                    conn.execute(
                        "INSERT INTO attempts(shift_id, idem_key, sim_ts, outcome, detail) "
                        "VALUES(?,?,?, 'SKIPPED', ?)",
                        (sid, idem, now, reason),
                    )
                    self.store.add_event(
                        conn,
                        sim_ts=now,
                        level="warn" if reason != "LOST_RECEIPT_EXPIRED" else "danger",
                        repo_id=rid,
                        message=(
                            f"第 {s['seq']} 班（due {s['due_ts']}）判定跳过："
                            f"{SKIP_REASON_TEXT[reason]}"
                        ),
                    )
                    summary["skipped"].append(
                        {"shift_id": sid, "repo_id": rid, "reason": reason}
                    )
                    continue

                # 2) 调度端虽未关联 Job，但集群可能已有同幂等键的 Job
                #    （丢回执后的窗口内重试走这里，保证每班至多一个 Job）
                existing = self.cluster.get_job_by_idem(idem)
                if existing is not None:
                    conn.execute(
                        "UPDATE shifts SET status='CREATED', cluster_job_id=?, "
                        "job_source='IDEMPOTENT_RETRY', pending_lost_receipt=0, "
                        "blocked_by_job_id=NULL, skip_reason=NULL, "
                        "updated_real_at=datetime('now') WHERE id=?",
                        (existing["job_id"], sid),
                    )
                    conn.execute(
                        "INSERT INTO attempts(shift_id, idem_key, sim_ts, outcome, "
                        "cluster_job_id, detail) VALUES(?,?,?, 'RECEIVED', ?, ?)",
                        (sid, idem, now, existing["job_id"], "idempotent replay"),
                    )
                    self.store.add_event(
                        conn,
                        sim_ts=now,
                        level="success",
                        repo_id=rid,
                        message=(
                            f"第 {s['seq']} 班幂等重试命中集群原 Job "
                            f"{existing['job_id']}，完成关联，未重复创建"
                        ),
                    )
                    summary["created"].append(
                        {
                            "shift_id": sid,
                            "repo_id": rid,
                            "job_id": existing["job_id"],
                            "source": "IDEMPOTENT_RETRY",
                        }
                    )
                    continue

                # 3) 同库前班仍在运行 -> 本班等待（不建 Job）
                occupied = self.cluster.find_running(rid)
                if occupied is not None:
                    if s["blocked_by_job_id"] != occupied["job_id"]:
                        conn.execute(
                            "UPDATE shifts SET blocked_by_job_id=?, "
                            "updated_real_at=datetime('now') WHERE id=?",
                            (occupied["job_id"], sid),
                        )
                        self.store.add_event(
                            conn,
                            sim_ts=now,
                            level="info",
                            repo_id=rid,
                            message=(
                                f"第 {s['seq']} 班等待：同库已有运行中 Job "
                                f"{occupied['job_id']}（通常为前一班），"
                                f"将在其结束后、3 分钟窗口内补建"
                            ),
                        )
                    summary["blocked"].append(
                        {
                            "shift_id": sid,
                            "repo_id": rid,
                            "blocked_by_job_id": occupied["job_id"],
                        }
                    )
                    continue

                # 4) 窗口有效且表面空闲 -> 真正在集群事务里创建。
                #    时间以本事务读到的 now 为准，占用以集群插入事务为准。
                try:
                    job = self.cluster.create_job(
                        idempotency_key=idem,
                        repo_id=rid,
                        shift_due_ts=s["due_ts"],
                        sim_now_ts=now,
                    )
                except ReceiptLost as exc:
                    conn.execute(
                        "UPDATE shifts SET pending_lost_receipt=1, "
                        "updated_real_at=datetime('now') WHERE id=?",
                        (sid,),
                    )
                    conn.execute(
                        "INSERT INTO attempts(shift_id, idem_key, sim_ts, outcome, detail) "
                        "VALUES(?,?,?, 'RECEIPT_LOST', 'cluster committed job but response lost')",
                        (sid, idem, now),
                    )
                    self.store.add_event(
                        conn,
                        sim_ts=now,
                        level="danger",
                        repo_id=rid,
                        message=(
                            f"第 {s['seq']} 班的创建请求：集群侧 Job 已创建并提交，"
                            f"但回执丢失，调度端未拿到 Job ID；可凭幂等键查回"
                        ),
                    )
                    summary["receipt_lost"].append(
                        {"shift_id": sid, "repo_id": rid, "idempotency_key": exc.idempotency_key}
                    )
                    continue
                except RepoOccupied as exc:
                    # 并发下“实际创建时的占用”推翻了前面的预检查
                    conn.execute(
                        "UPDATE shifts SET blocked_by_job_id=?, "
                        "updated_real_at=datetime('now') WHERE id=?",
                        (exc.running_job_id, sid),
                    )
                    conn.execute(
                        "INSERT INTO attempts(shift_id, idem_key, sim_ts, outcome, detail) "
                        "VALUES(?,?,?, 'OCCUPIED', ?)",
                        (sid, idem, now, f"occupied by {exc.running_job_id} at insert"),
                    )
                    summary["blocked"].append(
                        {
                            "shift_id": sid,
                            "repo_id": rid,
                            "blocked_by_job_id": exc.running_job_id,
                        }
                    )
                    continue

                source = "IDEMPOTENT_RETRY" if job.get("replayed") else "RECEIPT"
                conn.execute(
                    "UPDATE shifts SET status='CREATED', cluster_job_id=?, job_source=?, "
                    "pending_lost_receipt=0, blocked_by_job_id=NULL, "
                    "updated_real_at=datetime('now') WHERE id=?",
                    (job["job_id"], source, sid),
                )
                conn.execute(
                    "INSERT INTO attempts(shift_id, idem_key, sim_ts, outcome, "
                    "cluster_job_id, detail) VALUES(?,?,?, 'RECEIVED', ?, ?)",
                    (sid, idem, now, job["job_id"], source),
                )
                self.store.add_event(
                    conn,
                    sim_ts=now,
                    level="success",
                    repo_id=rid,
                    message=f"第 {s['seq']} 班已在集群创建 Job {job['job_id']}（{JOB_SOURCE_TEXT[source]}）",
                )
                summary["created"].append(
                    {"shift_id": sid, "repo_id": rid, "job_id": job["job_id"], "source": source}
                )

            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

        summary["state"] = self.state()
        return summary

    # ------------------------------------------------------------- lookup
    def _lookup_shift_locked(
        self, conn: sqlite3.Connection, row: sqlite3.Row, now: int
    ) -> dict[str, Any]:
        s = {k: row[k] for k in row.keys()}
        job = self.cluster.get_job_by_idem(s["idem_key"])
        if job is None:
            self.store.add_event(
                conn,
                sim_ts=now,
                level="warn",
                repo_id=s["repo_id"],
                message=(
                    f"第 {s['seq']} 班按幂等键 {s['idem_key']} 查询集群：未找到 Job"
                ),
            )
            return {"shift_id": s["id"], "found": False}

        was_skipped = s["status"] == "SKIPPED"
        conn.execute(
            "UPDATE shifts SET status='CREATED', cluster_job_id=?, job_source='LOOKUP', "
            "pending_lost_receipt=0, blocked_by_job_id=NULL, "
            "recovered_after_skip=?, updated_real_at=datetime('now') WHERE id=?",
            (job["job_id"], 1 if was_skipped else s["recovered_after_skip"], s["id"]),
        )
        conn.execute(
            "INSERT INTO attempts(shift_id, idem_key, sim_ts, outcome, cluster_job_id, detail) "
            "VALUES(?,?,?, 'RECOVERED', ?, 'lookup cluster by idempotency key')",
            (s["id"], s["idem_key"], now, job["job_id"]),
        )
        extra = "（该班此前已被记为跳过，查回后改记为已建）" if was_skipped else ""
        self.store.add_event(
            conn,
            sim_ts=now,
            level="success",
            repo_id=s["repo_id"],
            message=(
                f"第 {s['seq']} 班已从集群查回原始 Job {job['job_id']}{extra}；"
                f"集群实际创建时间 sim_ts={job['created_ts']}"
            ),
        )
        return {"shift_id": s["id"], "found": True, "job_id": job["job_id"], "was_skipped": was_skipped}

    def lookup_shift(self, shift_id: int) -> dict[str, Any]:
        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM shifts WHERE id=?", (int(shift_id),)
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise NotFound(f"班次 {shift_id} 不存在")
            now = int(
                conn.execute(
                    "SELECT value FROM meta WHERE key='sim_now_ts'"
                ).fetchone()["value"]
            )
            result = self._lookup_shift_locked(conn, row, now)
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        result["state"] = self.state()
        return result

    def reconcile_lost_receipts(self) -> dict[str, Any]:
        """一键查回所有 pending_lost_receipt=1 的班次（含已跳过的）。"""
        recovered: list[dict[str, Any]] = []
        not_found: list[int] = []
        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            now = int(
                conn.execute(
                    "SELECT value FROM meta WHERE key='sim_now_ts'"
                ).fetchone()["value"]
            )
            rows = conn.execute(
                "SELECT * FROM shifts WHERE pending_lost_receipt=1 ORDER BY id ASC"
            ).fetchall()
            for row in rows:
                r = self._lookup_shift_locked(conn, row, now)
                if r["found"]:
                    recovered.append(r)
                else:
                    not_found.append(r["shift_id"])
            if rows:
                self.store.add_event(
                    conn,
                    sim_ts=now,
                    level="success" if recovered else "warn",
                    message=(
                        f"批量查回完成：{len(recovered)} 个班找回集群原 Job，"
                        f"{len(not_found)} 个未找到"
                    ),
                )
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return {"recovered": recovered, "not_found": not_found, "state": self.state()}

    # ------------------------------------------------------------------ jobs
    def _write_finish_record_locked(
        self,
        conn: sqlite3.Connection,
        *,
        job: dict[str, Any],
        origin: str,
    ) -> bool:
        """在控制库事务内幂等写下 Job 结束日志 + 唯一一条结束事件。

        以集群首次写下的 end_result / ended_ts 为准。
        返回是否本次新插入（False = 日志早已存在，不重复写事件）。
        """
        job_id = job["job_id"]
        result = job["end_result"]
        ended_ts = int(job["ended_ts"])
        existing = conn.execute(
            "SELECT origin FROM job_finish_records WHERE job_id=?", (job_id,)
        ).fetchone()
        if existing is not None and existing["origin"] != "MIGRATED":
            # 正式日志已在：幂等，不重复写事件
            return False

        # MIGRATED 只是启动迁移的占位行，补记时升级为正式 BACKFILL 行
        conn.execute(
            "INSERT INTO job_finish_records(job_id, repo_id, end_result, ended_ts, origin) "
            "VALUES(?, ?, ?, ?, ?) "
            "ON CONFLICT(job_id) DO UPDATE SET "
            "repo_id=excluded.repo_id, end_result=excluded.end_result, "
            "ended_ts=excluded.ended_ts, origin=excluded.origin, "
            "real_at=datetime('now')",
            (job_id, job["repo_id"], result, ended_ts, origin),
        )
        # 引用该 Job 作为“前班占用”的等待班次解除引用
        conn.execute(
            "UPDATE shifts SET blocked_by_job_id=NULL WHERE blocked_by_job_id=?",
            (job_id,),
        )
        level = "success" if result == "SUCCEEDED" else "warn"
        if origin == "LIVE":
            message = (
                f"值班员结束 Job {job_id}，结果 {result}（模拟结束时间 sim_ts={ended_ts}）；"
                "同库后续班次现在可以补建"
            )
        else:
            message = (
                f"补记 Job {job_id} 的结束日志：集群早已结束为 {result}"
                f"（模拟结束时间 sim_ts={ended_ts}），以集群首次写下的结果为准"
            )
        self.store.add_event(
            conn, sim_ts=ended_ts, level=level, repo_id=job["repo_id"], message=message
        )
        return True

    def finish_job(self, job_id: str, result: str) -> dict[str, Any]:
        """值班员在网页上明确选择 SUCCEEDED / FAILED 结束 Job。

        并发/重复语义：
        - 集群侧 finish_job 本身幂等：仅 RUNNING 行会被翻转，返回 transitioned 标记；
        - 集群已结束的 Job，一律以集群首次写下的结果和模拟结束时间为准，
          后续请求（即便选择相反结果）只报告原结果，控制库事件流只写一条；
        - 集群翻转成功但控制库日志写入失败 -> 抛 ControlLogWriteFailed（可重试补记）。
        """
        if result not in ("SUCCEEDED", "FAILED"):
            raise ValidationError("result 只能是 SUCCEEDED 或 FAILED，请在页面上明确选择")
        before = self.cluster.get_job(job_id)
        if before is None:
            raise NotFound(f"集群 Job {job_id} 不存在")

        now = self.store.get_sim_now()
        # 集群事务裁决：只有第一个到达的结束请求能翻转 RUNNING，并写下 ended_ts
        job, transitioned = self.cluster.finish_job(job_id, now, result)
        job = dict(job)
        transitioned = bool(transitioned)

        if transitioned:
            origin = "LIVE"
            reported = result
            conflict = False
        else:
            # 集群早已结束（并发相反请求/重复请求/重启后的旧 Job）：以集群原结果为准
            origin = "BACKFILL"
            reported = job["end_result"]
            conflict = result != job["end_result"]

        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            inserted = self._write_finish_record_locked(conn, job=job, origin=origin)
            conn.execute("COMMIT")
        except Exception as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            # 集群结果已落盘且不可变，控制库日志可事后补记
            raise ControlLogWriteFailed(job_id, job["end_result"], int(job["ended_ts"])) from exc
        finally:
            conn.close()

        return {
            "job": {k: v for k, v in job.items() if k != "transitioned"},
            "transitioned": transitioned,
            "reported_result": reported,
            "requested_result": result,
            "conflict": conflict,
            "record_inserted": inserted,
            "state": self.state(),
        }

    def backfill_finish(self, job_id: str) -> dict[str, Any]:
        """对“集群已结束、控制库缺结束日志”的 Job 补记一条日志（幂等，可跨重启）。"""
        job = self.cluster.get_job(job_id)
        if job is None:
            raise NotFound(f"集群 Job {job_id} 不存在")
        if job["status"] == "RUNNING":
            raise ValidationError(f"Job {job_id} 仍在运行，尚未结束，无需补记")

        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT origin FROM job_finish_records WHERE job_id=?", (job_id,)
            ).fetchone()
            # MIGRATED 只是启动占位，不算“已正式记录”
            already = row is not None and row["origin"] != "MIGRATED"
            inserted = self._write_finish_record_locked(conn, job=job, origin="BACKFILL")
            conn.execute("COMMIT")
        except Exception as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ControlLogWriteFailed(
                job_id, job["end_result"], int(job["ended_ts"])
            ) from exc
        finally:
            conn.close()

        return {
            "job": job,
            "record_inserted": inserted,
            "already_recorded": already,
            "state": self.state(),
        }

    def backfill_all_pending(self) -> dict[str, Any]:
        """一键补记所有“集群已结束但控制库缺正式日志”的 Job（含 MIGRATED 占位）。"""
        recorded = self.store.list_formal_finish_record_ids()
        pending = [
            j for j in self.cluster.list_jobs(1000)
            if j["status"] != "RUNNING" and j["job_id"] not in recorded
        ]
        backfilled: list[str] = []
        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            now = self.store.get_sim_now()
            for job in pending:
                if self._write_finish_record_locked(conn, job=job, origin="BACKFILL"):
                    backfilled.append(job["job_id"])
            if backfilled:
                self.store.add_event(
                    conn,
                    sim_ts=now,
                    level="warn",
                    message=f"一键补记 {len(backfilled)} 条集群已结束但控制库缺失的结束日志",
                )
            conn.execute("COMMIT")
        except Exception as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ControlLogWriteFailed("", "", 0) from exc
        finally:
            conn.close()
        return {"backfilled": backfilled, "state": self.state()}

    def _backfill_legacy_finished_jobs(self) -> None:
        """启动迁移：升级前已结束、但新表中没有结束日志的 Job，先占位标记 MIGRATED。

        不补造历史事件（当时没有事件就是没有）；这些 Job 在页面上会提示
        “结束日志缺失”，值班员可随时点补记，补记时才写下一条事件流记录。
        """
        recorded = self.store.list_finish_record_ids()
        legacy = [
            j for j in self.cluster.list_jobs(1000)
            if j["status"] != "RUNNING" and j["job_id"] not in recorded
        ]
        if not legacy:
            return
        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            for job in legacy:
                conn.execute(
                    "INSERT OR IGNORE INTO job_finish_records"
                    "(job_id, repo_id, end_result, ended_ts, origin) "
                    "VALUES(?, ?, ?, ?, 'MIGRATED')",
                    (job["job_id"], job["repo_id"], job["end_result"], int(job["ended_ts"])),
                )
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # ------------------------------------------------------------------ reset
    def reset(self) -> dict[str, Any]:
        """删除两个 SQLite 库并重建初始演练（主要给反复演练/自动化测试用）。"""
        for p in (
            Path(self.store.path),
            Path(self.store.path + "-wal"),
            Path(self.store.path + "-shm"),
            Path(self.cluster.path),
            Path(self.cluster.path + "-wal"),
            Path(self.cluster.path + "-shm"),
        ):
            try:
                p.unlink()
            except FileNotFoundError:
                pass
        self.store.init_schema()
        self.cluster.init_schema()
        self._ensure_all_shifts()
        now = self.store.get_sim_now()
        conn = self.store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self.store.add_event(
                conn, sim_ts=now, level="info", message="演练环境已重置，模拟时钟回到初始锚点"
            )
            conn.execute("COMMIT")
        finally:
            conn.close()
        return self.state()

    # ------------------------------------------------------------------ state
    def state(self) -> dict[str, Any]:
        now = self.store.get_sim_now()
        repo_rows = self.store.list_repos()
        repos: list[dict[str, Any]] = []
        for r in repo_rows:
            d = {"id": r["id"], "name": r["name"]}
            d["fault_armed"] = self.cluster.is_lost_receipt_armed(r["id"])
            running = self.cluster.find_running(r["id"])
            d["running_job_id"] = running["job_id"] if running else None
            repos.append(d)

        conn = self.store.connect()
        try:
            shift_rows = conn.execute(
                "SELECT * FROM shifts ORDER BY due_ts DESC, repo_id ASC, id DESC LIMIT 300"
            ).fetchall()
            shifts_raw = [dict(r) for r in shift_rows]
        finally:
            conn.close()

        jobs = self.cluster.list_jobs(1000)
        jobs_by_id = {j["job_id"]: j for j in jobs}
        finish_records = self.store.list_finish_record_ids()
        # MIGRATED 是升级占位，页面仍提示“可补记”；需要单独取 origin
        conn2 = self.store.connect()
        try:
            migrated_rows = conn2.execute(
                "SELECT job_id FROM job_finish_records WHERE origin='MIGRATED'"
            ).fetchall()
        finally:
            conn2.close()
        migrated_ids = {r["job_id"] for r in migrated_rows}
        for j in jobs:
            j["control_log_recorded"] = j["job_id"] in finish_records
            # MIGRATED 占位不算“已补记”，仍允许值班员补一条正式事件
            j["finish_pending_backfill"] = (
                j["status"] != "RUNNING"
                and (j["job_id"] not in finish_records or j["job_id"] in migrated_ids)
            )

        shifts: list[dict[str, Any]] = []
        stats = {"created": 0, "waiting": 0, "skipped": 0, "upcoming": 0,
                 "running_jobs": 0, "lost_receipt": 0}
        for s in shifts_raw:
            due, deadline = s["due_ts"], s["deadline_ts"]
            linked = jobs_by_id.get(s["cluster_job_id"]) if s["cluster_job_id"] else None
            blocked_job = jobs_by_id.get(s["blocked_by_job_id"]) if s["blocked_by_job_id"] else None

            if due > now:
                bucket = "upcoming"
                stats["upcoming"] += 1
            elif s["status"] == "CREATED":
                bucket = "created"
                stats["created"] += 1
            elif s["status"] == "SKIPPED":
                bucket = "skipped"
                stats["skipped"] += 1
            else:
                stats["waiting"] += 1
                if now >= deadline:
                    bucket = "expired_pending"
                elif blocked_job is not None and blocked_job.get("status") == "RUNNING":
                    bucket = "blocked"
                else:
                    bucket = "ready"

            if s["pending_lost_receipt"]:
                stats["lost_receipt"] += 1

            shifts.append({
                **s,
                "bucket": bucket,
                "seconds_to_deadline": deadline - now,
                "window_length_sec": MAKEUP_WINDOW_SEC,
                "linked_job": linked,
                "blocked_job": blocked_job,
                "skip_reason_text": SKIP_REASON_TEXT.get(s["skip_reason"], s["skip_reason"]),
                "job_source_text": JOB_SOURCE_TEXT.get(s["job_source"], s["job_source"]),
                "can_lookup": s["status"] != "CREATED" or linked is None,
            })

        running_jobs = [j for j in jobs if j["status"] == "RUNNING"]
        stats["running_jobs"] = len(running_jobs)
        pending_backfill = [j["job_id"] for j in jobs if j["finish_pending_backfill"]]
        stats["finish_pending_backfill"] = len(pending_backfill)

        return {
            "ok": True,
            "server_time_real": time.strftime("%Y-%m-%d %H:%M:%S"),
            "sim_now_ts": now,
            "interval_sec": SHIFT_INTERVAL_SEC,
            "window_sec": MAKEUP_WINDOW_SEC,
            "anchor_ts": ANCHOR_TS,
            "stats": stats,
            "repos": repos,
            "shifts": shifts,
            "running_jobs": running_jobs,
            "recent_jobs": jobs[:30],
            "finish_pending_jobs": pending_backfill,
            "events": self.store.list_events(50),
        }
