# 备份校验调度演练台（Flask + 双 SQLite 库 + Docker Compose）

一个可反复演练“备份校验每 10 分钟一班、到点后 3 分钟内补建 Job、前班运行中本班等待、
满 3 分钟跳过、回执丢失后仍可从集群查回原 Job、并发调度不重不串”的交互演练台。

- 值班员可在页面上：**推进模拟时钟 → 触发调度 → 选择“成功/失败”结束 Job**，并可布置一次性“丢回执”故障、
  按班次/一键从集群查回 Job、对写入失败的结束日志做补记。
- **演练控制库 `drill.db`** 保存模拟时钟、班次状态、调度尝试、事件流与每 Job 唯一的结束日志（`job_finish_records`）。
- **模拟集群库 `cluster.db`** 独立保存真正的 Job，带幂等唯一键和
  “同一备份库至多一个 RUNNING”的部分唯一索引。
- 两个库都在 `DATA_DIR`（容器内 `/data`），Compose 用命名卷持久化，重启后接着演练。

---

## 1. 快速开始

### 1.1 推荐：Docker Compose

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

- 页面：<http://localhost:8000>
- 健康检查：<http://localhost:8000/api/health>
- 数据持久化在 Compose 命名卷 `drill-data`（映射容器 `/data`，内含 `drill.db`、`cluster.db`）。

```bash
docker compose restart        # 重启：时钟/班次/Job 全保留
docker compose down           # 停止但保留数据卷，再 up 仍可接着练
docker compose down -v        # 连数据卷一起删除（恢复全新演练）
```

### 1.2 本地直接运行（不用 Docker）

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 方式 A：Flask 自带服务器
python -m app.web             # http://127.0.0.1:8000

# 方式 B：与 Docker 完全一致的多 worker 启动方式
DATA_DIR=./data gunicorn --preload --workers 4 \
  --bind 127.0.0.1:8000 app.web:app
```

不设 `DATA_DIR` 时，两个 SQLite 库默认落在仓库根目录 `./data/`（已被 `.gitignore` 忽略）。

### 1.3 自动化核验脚本

```bash
# 核心状态机/并发/重启单测（只用标准库 + 本仓库代码）
PYTHONPATH=. python3 -m unittest tests.test_drill -v

# 对已启动服务做 30 项 HTTP 端到端核验（含并发调度、并发相反结束、丢回执、超期、查回、写失败补记）
pip install requests
BASE_URL=http://127.0.0.1:8000 DATA_DIR=./data python3 scripts/e2e_check.py
```

---

## 2. 需求 → 实现对照

| 题目要求 | 实现方式 |
| --- | --- |
| 每 10 分钟一班，到点起 3 分钟可补建 | 固定网格 `due_ts = 锚点 + k*600`，`deadline_ts = due_ts + 180`；`now >= deadline` 即“满 3 分钟”判跳过，`deadline-1s` 仍可建（有边界单测） |
| 推进时钟 / 触发调度 / 结束 Job | 页面按钮 + JSON API：`/api/clock/advance`、`/api/scheduler/run`、`/api/jobs/<id>/finish` |
| 模拟集群用 SQLite **独立**保存 Job | 独立文件 `cluster.db` 与独立模块 `app/cluster.py`；控制面 `drill.db` 只存“关联结果”，不是 Job 真相源 |
| 创建成功后丢一次回执 | 每个备份库一个一次性开关，故障标记在集群创建事务内与 Job 插入**同一事务原子消费**，恰好丢一次；抛 `ReceiptLost`，且异常刻意不带 Job ID |
| 前班运行中，本班等它结束再补 | 调度时查集群同库 `RUNNING` Job → 本班保持 `WAITING` 并记录 `blocked_by_job_id`；结束前班后再次触发，窗口内即补建 |
| 满 3 分钟就跳过 | 到截止后触发调度 → `SKIPPED`，原因细分为 `BUSY_TIMEOUT`（前班占用到期）/ `WINDOW_EXPIRED`（无人占用但超期）/ `LOST_RECEIPT_EXPIRED`（回执丢失且补跑到期） |
| 每班最多一个 Job | 每班一个确定性幂等键 `backup-verify:<repo>:<due_ts>`，集群库 `idempotency_key UNIQUE`；窗口内重试走幂等重放，返回原 Job |
| 同一备份库不能同时两班运行 | 集群库部分唯一索引 `ux_jobs_one_running_per_repo ON jobs(repo_id) WHERE status='RUNNING'`，加 `BEGIN IMMEDIATE` 内“查占用→插入”，索引做并发兜底 |
| 并发调度以实际创建时的时间和占用为准 | 调度轮次在控制库 `BEGIN IMMEDIATE` 内**重读模拟时钟**并串行化；最终时间用该值写入 Job，占用以集群创建事务/唯一索引在 INSERT 瞬间裁决（有 24 线程调度 + 20 线程抢占用测试） |
| 结束 Job 必须明确选成功/失败 | 页面运行中 Job 提供“结束 · 成功 / 结束 · 失败”两个按钮；API 不再默认 SUCCEEDED，缺省或非法 result 返回 400 |
| 并发相反结束只认集群首次结果 | 集群 `finish_job` 在 `BEGIN IMMEDIATE` 内幂等翻转，仅第一个请求能改 RUNNING；后续请求（含相反结果）一律报告集群首次写下的 `end_result/ended_ts`，控制库事件流只写一条与之相符的结束记录 |
| 控制库写失败可重试、可补记 | 集群已结束但控制库结束日志写失败时返回 `503 retryable`；控制库新表 `job_finish_records`（job_id 主键）作为每 Job 唯一日志锚点，刷新/重启后页面提示“可补记”，可单条或一键补记，补记幂等 |
| 缺结束日志不阻塞下一班 | 同库 RUNNING 占用以集群库为准释放；控制库恢复可写后，下一班在补跑窗口内即可开跑，无需等日志补齐 |
| 重启后接着演练 | 模拟时钟、班次、事件、故障开关、Job、结束日志全部落盘；启动时把升级前已结束但无日志的 Job 标记为 `MIGRATED` 占位（不伪造历史事件），值班员补记后升级为正式 `BACKFILL` 日志 |
| 页面按班次显示等待/跳过/已建 | 班次表展示：未到点 / 等待补建 / 等待前班 / 窗口已过待判定 / 已建 / 已跳过，以及回执丢失、查回来源、倒计时、Job 状态与操作 |
| 回执丢了、补跑到期，仍能查回原 Job | 任意时刻可 `POST /api/shifts/<id>/lookup` 或 `/api/reconcile`，按幂等键直查 `cluster.db`；查到后班次转 `CREATED / LOOKUP`，并保留“曾跳过、超期后查回”标记与事件 |

预置了两个备份库 `repo-alpha`、`repo-beta`：同库互斥，不同库的 Job 可以同时运行。

---

## 3. 状态机与关键时序

班次在控制库只有三态：`WAITING / CREATED / SKIPPED`，页面再派生出更细的展示桶
（`ready / blocked / expired_pending / created / skipped / upcoming`）。

一轮 `run_scheduling(repo_id?)`（`app/engine.py`）：

1. 控制库 `BEGIN IMMEDIATE`，在事务内重读 `sim_now_ts`（推进时钟也要拿同一把写锁，
   因此不存在“判定后时钟被别的请求改掉”的窗口），并补齐网格班次。
2. 取所有 `due_ts <= now` 且 `WAITING` 的班次，按库、到点时间升序处理。
3. `now >= deadline_ts` → 记 `SKIPPED`（保留 `pending_lost_receipt`，不影响事后查回）。
4. 先按幂等键查集群：若已有 Job（丢回执后的窗口内重试）→ 直接关联为
   `CREATED / IDEMPOTENT_RETRY`，不重复建。
5. 查同库 `RUNNING`：有 → 记 `blocked`，本班继续等待。
6. 调 `ClusterDB.create_job()`：集群库 `BEGIN IMMEDIATE` 内再查幂等键、查占用、INSERT，
   并靠两条 UNIQUE/部分唯一索引兜底；返回正常回执，或在提交后抛一次性 `ReceiptLost`，
   或在 INSERT 撞占用时抛 `RepoOccupied`（调度端据此回到等待）。
7. 收到回执才把班次置 `CREATED` 并写 `cluster_job_id`；丢回执只置 `pending_lost_receipt=1`。

> 设计上“推进时钟”不会偷偷触发调度，必须由值班员显式点“触发调度”。
> 这样每一步因果都可在演练中看清，也方便制造“超期未触发 → 再触发判跳过”的场景。
> 页面每 5 秒静默刷新一次。

### 丢回执 + 超期 + 查回的完整故事

```
窗口内触发 ──► cluster.db INSERT Job 并 COMMIT
             同事务消费一次性故障开关
             调度端收到 ReceiptLost（拿不到 job_id），班次仍 WAITING/pending=1
推进时钟 > 3 分钟并触发 ──► 班次 SKIPPED/LOST_RECEIPT_EXPIRED（pending 仍保留）
点“查回集群 Job” ──► SELECT ... WHERE idempotency_key=? 命中原始行
                  班次改 CREATED/job_source=LOOKUP/recovered_after_skip=1
```

即使控制库的“跳过”判定已经发生，集群里的原始 Job 行与全部审计事件都不会被删除。

### 结束 Job 的并发与补记语义

```
值班员点“结束 · 成功/失败”
  └─► 集群库 BEGIN IMMEDIATE：
        RUNNING  -> 第一个事务翻转，写下 end_result + ended_ts（模拟时间），transitioned=true
        已结束   -> 不改写，原样返回首次结果，transitioned=false
  └─► 控制库 BEGIN IMMEDIATE：
        job_finish_records 按 job_id 幂等插入（每 Job 至多一条）
        + 事件流写唯一一条结束记录（消息内含集群结果与模拟结束时间）
```

- 同一 Job 并发/重复收到**相反**结束请求时，只有一个请求能翻转集群；
  其余请求拿到的 `reported_result` 恒等于集群首次结果，`conflict=true` 提示被忽略，
  事件流不会出现“又成功又失败”的两条记录。
- 集群翻转已提交、控制库日志却写失败（磁盘只读/I/O 错误等）：接口返回
  `503 {"error":"control_log_write_failed","retryable":true}`，集群结果不受影响；
  页面横幅与集群 Job 表提示“可补记”，刷新页面或服务重启后入口仍在。
- 控制库 `job_finish_records` 是结束日志的幂等锚点；升级前已结束的旧 Job 在启动时
  先得到 `MIGRATED` 占位行（不补造历史事件），值班员补记后升级为 `BACKFILL` 正式行。
- 同库能否开下一班只看集群库的 RUNNING 占用，与控制库结束日志是否补齐无关。

---

## 4. HTTP API 一览

| 方法 & 路径 | 作用 |
| --- | --- |
| `GET /api/state` | 页面所需全部状态（时钟、库、班次派生状态、运行 Job、事件、统计） |
| `GET /api/health` | 健康检查 |
| `GET /api/cluster/jobs?repo_id=` | **直接读集群库**，核对集群原始 Job |
| `POST /api/clock/advance` | body `{"seconds": 60}`，只允许正整数（≤86400） |
| `POST /api/scheduler/run` | body 可选 `{"repo_id":"repo-alpha"}`；不传 = 全部库 |
| `POST /api/jobs/<job_id>/finish` | body **必传** `{"result":"SUCCEEDED"|"FAILED"}`；集群已结束时返回原结果与 `conflict/transitioned` 标记；控制库写失败返回 `503` 且 `retryable=true` |
| `POST /api/jobs/<job_id>/backfill` | 对“集群已结束、控制库缺结束日志”的 Job 补记（幂等，可跨重启） |
| `POST /api/jobs/backfill-pending` | 一键补记所有待补记的结束日志 |
| `POST /api/faults/lost-receipt` | `{"repo_id":"...","armed":true}`，一次性故障布置/取消 |
| `POST /api/shifts/<id>/lookup` | 按幂等键从集群查回单个班的原 Job |
| `POST /api/reconcile` | 一键查回所有 `pending_lost_receipt=1` 的班 |
| `POST /api/drill/reset` | 删除并重建两个 SQLite 库，回到 10:00 初始演练 |

### 用 curl 走一遍两条关键路径

```bash
B=http://127.0.0.1:8000
curl -X POST $B/api/drill/reset

# 路径 A：前班占用 → 超期跳过
curl -X POST $B/api/scheduler/run -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
# 从 /api/state 取第 1 班 cluster_job_id 记为 J1
curl -X POST $B/api/clock/advance -H 'Content-Type: application/json' -d '{"seconds":600}'
curl -X POST $B/api/scheduler/run  -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
curl -X POST $B/api/clock/advance -H 'Content-Type: application/json' -d '{"seconds":240}'
curl -X POST $B/api/scheduler/run  -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
# 第 2 班此时 SKIPPED/BUSY_TIMEOUT；结束 J1 后再推进可继续后面的班

# 路径 B：丢回执 → 补跑到期 → 查回原 Job
# 先结束路径 A 里仍在运行的 J1（用上面 /api/state 查到的 cluster_job_id）
curl -X POST $B/api/jobs/<J1_ID>/finish -H 'Content-Type: application/json' -d '{"result":"SUCCEEDED"}'
curl -X POST $B/api/clock/advance -H 'Content-Type: application/json' -d '{"seconds":360}'  # 到 10:20
curl -X POST $B/api/faults/lost-receipt -H 'Content-Type: application/json' \
     -d '{"repo_id":"repo-alpha","armed":true}'
curl -X POST $B/api/scheduler/run -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
curl -X POST $B/api/clock/advance -H 'Content-Type: application/json' -d '{"seconds":240}'
curl -X POST $B/api/scheduler/run -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
# 从 /api/state 取第 3 班 id：SKIPPED + LOST_RECEIPT_EXPIRED + pending_lost_receipt=1
curl -X POST $B/api/shifts/<SHIFT_DB_ID>/lookup
curl "$B/api/cluster/jobs?repo_id=repo-alpha"   # 集群原始行始终都在
```

---

## 5. 目录结构

```
/workspace
├── Dockerfile                 # python:3.11-slim + gunicorn --preload -w4，非 root，HEALTHCHECK
├── docker-compose.yml         # web:8000 + 命名卷 drill-data:/data
├── requirements.txt           # Flask 3.x、gunicorn 23+
├── app/
│   ├── config.py              # 600s/180s 规则、锚点 2026-11-26 10:00 +08、DATA_DIR
│   ├── timeutil.py            # UTC+8 模拟时间格式化
│   ├── cluster.py             # 模拟集群 cluster.db：Job CRUD、占用约束、一次性丢回执
│   ├── store.py               # 控制库 drill.db schema/连接/事件
│   ├── engine.py              # 班次状态机、调度轮、查回、重置、state 组装
│   ├── web.py                 # Flask 工厂 + 页面 + JSON API + 错误处理
│   ├── templates/index.html   # 演练台页面
│   └── static/{styles.css,app.js}
├── tests/test_drill.py        # 12 项单测/并发竞争/重启测试
└── scripts/e2e_check.py       # 30 项 HTTP 端到端核验
```

---

## 6. 实测结果（交付前已执行）

实测环境：本沙箱 Debian、Python 3.11.2、SQLite 3.40.1、Node v22.23.4；
宿主机原本没有 pip/Flask，已在独立目录安装 Flask 3.1.3、gunicorn 27.0.1、requests 用于实测。

### 6.1 核心测试：20/20 通过

```
$ PYTHONPATH=/tmp/pylibs:/workspace python3 -m unittest tests.test_drill -v
...（前 12 项原有用例全部保留并适配新签名）...
test_finish_requires_explicit_result ... ok
test_finish_success_and_failed_results_persist ... ok
test_concurrent_opposite_finish_keeps_first_result_and_single_event ... ok  # 成功/失败并发
test_later_request_reports_original_result_no_new_event ... ok
test_control_write_failure_then_backfill_after_recovery ... ok               # 写失败后补记
test_missing_control_log_does_not_block_next_shift_in_window ... ok
test_backfill_survives_restart_and_legacy_migration ... ok                   # 重启+MIGRATED
test_backfill_all_pending_covers_migrated_placeholder ... ok
----------------------------------------------------------------------
Ran 20 tests — OK
```

其中：20 个混合 SUCCEEDED/FAILED 并发请求打同一 Job，集群仅翻转 1 次、
控制库仅 1 条结束日志、事件流仅 1 条结束记录，所有响应报告同一首次结果；
另用 30 线程分两轮压测，第二轮 10 个请求不会新增任何记录。

### 6.2 HTTP 端到端：30/30 通过（gunicorn `--preload --workers 4`）

按 Docker 的同一 WSGI 入口和多 worker 模型在 `127.0.0.1:8765` 实跑
（全新 `DATA_DIR=/tmp/drill-e2e`），除原有的并发调度/丢回执/超期/查回用例外，
结束相关的关键输出：

```
[PASS] 结束接口返回集群首次结果与显式选择一致
[PASS] 相反结束请求被忽略并报告集群原结果
[PASS] 重复结束请求幂等且不重复写事件
[PASS] 并发相反结束：仅一次翻转且全部报告集群首次结果 -- transitioned=1 reported={'FAILED'}
[PASS] 事件流只有一条与集群结果相符的结束记录 -- events=1
[PASS] 控制库写失败时返回 503 且标记 retryable
[PASS] 写失败后集群结果仍落盘为 FAILED
[PASS] 页面状态识别出待补记的结束日志
[PASS] 恢复后补记成功且以集群首次结果为准
[PASS] 补记接口幂等，不重复写日志
[PASS] 补记后待补记计数清零
[PASS] 补记只产生一条结束事件
共 30 项检查，失败 0 项 — ALL E2E CHECKS PASSED
```

另用独立服务实测“写失败 → 恢复 → 不补日志先开下一班 → 再补记”的完整顺序
（`/tmp/retry_check.py`，10 项断言全过），确认补跑窗口不被缺失的结束日志阻塞。

### 6.3 重启后接着演练：通过

对 4-worker gunicorn 发 SIGTERM 停服、用**同一 DATA_DIR** 重新启动后：

```
[PASS] 重启后时钟/跳过班/查回班全部保留: 1795660320 {... 'created':4,'skipped':1 ...}
[PASS] 重启后可继续推进时钟并正确调度（新班被运行中前班挡住）
[PASS] cluster.db 中查回的原始 Job 重启后仍在，alpha 共 3 个 Job
```

### 6.4 页面渲染：jsdom 16 项断言通过

用 jsdom 加载真实 `index.html/app.js`，喂入真实 `/api/state` 以及人为构造的
“运行中 Job / 已结束缺结束日志 / 已记录 / 待补记横幅”状态：成功/失败双按钮接线、
补记按钮、横幅计数、集群 Job 表的日志状态、事件流、显式 `result` 请求体、
`/backfill` 调用均无 JS 运行时错误。`node --check app.js` 也通过。
（注：jsdom 的 `outside-only` 模式不编译内联 `onclick` 属性，交互断言通过
直接调用页面暴露的 `window.finishJob/backfillJob` 完成，属性接线由 DOM 断言覆盖。）

### 6.5 Docker 制品的核对

- `docker-compose.yml` 已用 PyYAML 解析：服务 `web` 构建 `.`、`8000:8000`、
  命名卷 `drill-data:/data`、`restart: unless-stopped`、healthcheck 齐全。
- Dockerfile 的 healthcheck 单行 Python 已在本机用等价 URL 实跑通过。
- 容器启动命令所用的 `app.web:app` 已用**完全相同的 gunicorn 参数**（含 `--preload -w4`）
  实测通过；容器内仅路径/端口不同（`DATA_DIR=/data`、绑定 `0.0.0.0:8000`）。

---

## 7. 余项与已知限制（如实说明）

1. **本沙箱没有安装/运行 Docker（也无 Podman/nerdctl，无 `/var/run/docker.sock`）**，
   因此我无法在这里字面执行 `docker compose up --build`。已做到的最大等价验证是：
   用相同的 Python 3.11 依赖与完全相同的 gunicorn 多 worker 启动行跑通 30 项 HTTP 核验，
   并静态校验 Compose YAML / healthcheck。交付到有 Docker 的环境后，
   `docker compose up --build` 应为一条命令成功；若构建有网络镜像问题可改用国内 pip 源。
2. 这是**演练/教学工具**：没有登录鉴权、没有多用户权限隔离，定位为本机或可信内网使用。
3. 时钟是**手动推进的模拟时钟**，没有挂真实定时器；这是刻意设计（保证演练步骤确定、
   可重复、可测试），不是缺陷。需要“自动播片”时可后续加一个按固定间隔调用 advance+run 的开关。
4. 并发正确性依赖 SQLite 写锁与两条约束，调度轮在控制库侧全局串行化；
   对演练规模绰绰有余，但不应外推为生产级分布式调度。
5. “重置演练”会删除两个 SQLite 文件（页面上有二次确认）；正常 `restart/down/up` 不删卷，
   只有 `docker compose down -v` 或手动调 reset 才会清空。
6. 未做真实浏览器截图像素级验收（环境无 Chromium），已用 jsdom 断言 + 静态资源 200 替代；
   CSS 为手写无外部 CDN，离线可用。
