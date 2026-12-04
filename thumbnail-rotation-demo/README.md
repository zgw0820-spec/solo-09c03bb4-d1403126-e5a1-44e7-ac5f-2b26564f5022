# 缩略图服务 · 工作进程轮换演练

一个可运行的 FastAPI 演练场：派发**普通 / 延时样例任务**，由真实的本地工作进程用
Pillow 生成缩略图；轮换工作进程时，**同名替身 `thumb-worker` 立即接新单，旧进程
优雅排空手头任务后退出**。两代进程分别从零累计上报，收集端用确定性幂等键保证
**重复 / 迟到 / 重启补发都不多计、不冲账**；网页可暂停 / 恢复收数，暂停期间
`/metrics` 仍按 Prometheus 格式提供已入账总数，恢复后自动补齐旧代最后的成功量，
页面明确展示旧进程是否退出、计数是否补齐。

## 架构

```
浏览器演练页 web/index.html
        │  同源 HTTP
        ▼
┌─────────────────────────────── collector（FastAPI, :8000）──────────────────────────────┐
│  / 演练页   /api/state  /api/tasks/dispatch|claim|complete  /api/control/pause            │
│  /api/rotate（代理监管器）  /api/reports（幂等入账/暂存）  /api/generations/*  /metrics    │
│  SQLite（WAL）：kv 开关 · tasks 队列 · generations 代次 · report_events 幂等事件 · log      │
│  /thumbnails/* 静态产物（共享卷）                                                           │
└───────────────▲───────────────────────────────────────────────▲───────────────────────────┘
                │ 领任务 / 回报 / 心跳（HTTP，失败重试）          │ /rotate、/state
┌───────────────┴──────────────────────────────┐   ┌────────────┴──────────────────────────┐
│ worker 代次进程 g1 / g2 …（python -m app.worker）│   │ supervisor（python -m app.supervisor,:8081）│
│ 2 个任务线程：Pillow 渲染 800x600 源图 → 192x144  │   │ 启动第一代；POST /rotate 先起新代，      │
│ JPEG；独立 reporter 线程带退避重试；心跳线程；     │   │ 再 SIGTERM 旧代；转发子进程日志；       │
│ 收 SIGTERM 后停止领新单、等在途任务、 flush 上报、 │   │ 序号持久化到 worker-state 卷，          │
│ 发 finalize(declared_success) 后 exit 0            │   │ 监管器重启也不复用代次 id               │
└───────────────────────────────────────────────────┘   └─────────────────────────────────────────┘
        │ 写 JPEG（共享 thumbnails 卷）◄──────────────────────┘
```

Docker Compose 两个服务共用同一镜像（不同启动命令）：

| 服务 | 启动命令 | 端口 | 卷 |
|---|---|---|---|
| `collector` | `uvicorn app.collector:app --host 0.0.0.0 --port 8000` | `8000` | `collector-data:/data`（SQLite）、`thumbnails:/data/thumbnails` |
| `worker` | `python -m app.supervisor` | `8081`（便于直接看监管器） | `thumbnails:/data/thumbnails`、`worker-state:/data/worker-state` |

## 方式一：Docker Compose 启动整套演练（推荐）

```bash
cd thumbnail-rotation-demo
docker compose up --build
```

打开 <http://localhost:8000>。另可查看：

- Prometheus 指标：<http://localhost:8000/metrics>
- 监管器代次状态：<http://localhost:8081/state>
- 日志：`docker compose logs -f worker`（能看到每代 worker 的领任务、出图、上报、排空日志）

停止 / 重置：

```bash
docker compose stop                 # 停止（数据卷保留，再 up 后接着算）
docker compose down                 # 停止并删除容器，保留命名卷（计数仍在）
docker compose down -v              # 连同数据卷彻底重置（从零开始）
```

### “检查出图卷”三种挂载形态（可启动的 Compose 演示）

页面左侧 ③ 卡片的 **检查出图卷** 按钮会：监管器在它自己挂载的缩略图目录写入
本轮专用探测文件 → 收集端从自己挂载读取并逐字节比对 → 一致才报通过。
每种形态都是一个可启动的 Compose 组合（默认 `docker-compose.yml` 即“同卷”）：

| 形态 | 启动命令 | 预期页面结论 |
|---|---|---|
| 同卷（默认） | `docker compose up --build` | ✓ 通过：收集端读到相同字节 |
| 写端只读 | `docker compose -f docker-compose.yml -f compose-mounts/readonly-writer.yml up --build` | ✗ 写入失败（监管器的缩略图挂载 `:ro`） |
| 两端不同可写卷 | `docker compose -f docker-compose.yml -f compose-mounts/separate-volumes.yml up --build` | ✗ 已写入，但收集端读不到原内容 |

> 后两种形态下 worker 无法写出缩略图（写端只读）或收集端看不到产物（不同卷），
> 派发任务/看图失败是预期的；它们的用途仅是验证“检查出图卷”的三种判定与挂载路径展示。
> 检查本身不占出图线程、不派发任务、不改成功计数与暂存计数，可随时在演练中途点击。

> 若宿主 8000/8081 端口被占用，可改 `docker-compose.yml` 的 `ports` 映射。
> 延时任务默认模拟耗时 10s（`DELAYED_WORK_SECONDS`），想快速演练可在
> `docker-compose.yml` 的 worker/collector 环境变量里调小（例如 `"3"`，
> 两端保持一致即可；任务耗时由收集端派单时写入任务行）。

### 推荐演练时序（与页面左侧核对清单对应）

1. 页面选择「延时任务 ×2」快速按钮派发两个延时任务（也可先派普通任务看即时出图）。
2. 等代次表中 **g1** 的在途数变为 2（两个延时任务都被旧代领走）。
3. 点 **暂停收数**：`/metrics` 的 `thumbnail_success_total` 冻结在当前已入账值；
   此时新上报被收集端持久化为「暂存」。
4. 点 **轮换工作进程**：监管器立即启动 **g2（进程名仍是 `thumb-worker`）** 接新单，
   并向 g1 发 SIGTERM。可再点「普通 ×2」，这些新任务由 g2 完成。
5. 观察代次表：g1 先显示「排空中」，两个延时任务做完后日志出现
   `task ... done`、`finalize sent: declared_success=5`，随后 g1 变为
   **已退出（rc=0）**；此时因暂停，g1 末两条仍显示「等待补齐 3/5」之类状态。
6. 点 **恢复收数**：收集端在一个事务里把全部暂存事件入账（页面提示补齐条数），
   g1 行变为绿色 **✓ 计数已补齐（booked == declared）**，全局累计与
   `/metrics` 一致并跨代继续增长。
7. 点 **重发最近一条上报（幂等演练）**：链路以 HTTP 重放最近事件，返回
   `duplicate`，总数不变；上报流水里该行重复计数 +1。
8. 重启收集端验证续算：

   ```bash
   docker compose restart collector
   # 重启后打开 /metrics，总量仍是重启前的已入账值；
   # 再点几次“重发最近一条上报”，全部 duplicate，总量不变。
   ```

   也可以直接跑自动校验脚本（见下），它会自动完成含两次收集端重启的全流程断言。

## 方式二：本地普通进程运行（无 Docker 时）

需要 Python 3.11+ 与 Pillow/FastAPI（`requirements.txt`）。

```bash
cd thumbnail-rotation-demo
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt     # 若系统缺 ensurepip，可用：uv venv .venv && uv pip install -r requirements.txt

DELAYED_WORK_SECONDS=3 NORMAL_WORK_SECONDS=0.3 bash scripts/run_local.sh
# 打开 http://127.0.0.1:8000
bash scripts/stop_local.sh                    # 回收监管器/收集端/所有 worker 代次
```

本地数据写在 `./data/`（已 gitignore）；`scripts/stop_local.sh` 先 TERM 监管器
（由它优雅回收 worker 代次），再 TERM 收集端，最后按模块名兜底清理。

## 自动校验

```bash
# 进程内幂等 / 暂停 / 补齐 / Prometheus 渲染 / 探测（32 项断言，秒级）
.venv/bin/python tests/test_idempotency.py

# 全流程 E2E：在 /tmp 建隔离数据目录，真实拉起 collector + supervisor + worker，
# 用 3s 延时任务跑完整剧本，含幂等重放、暂停-轮换-排空-恢复补齐、
# 两次收集端重启与补发去重、同卷探测、7 张缩略图尺寸校验（49 项检查，约 1 分钟）
.venv/bin/python scripts/e2e_check.py

# 出图卷探测专项 E2E：真实拉起进程并按需布置“同卷 / 写端只读 / 两端不同卷 /
# 监管器停 / 监管器挂起 / 收集端中途重启”等场景（39 项检查，约 40 秒）
.venv/bin/python scripts/probe_e2e_check.py

# 页面探测按钮的 DOM/交互检查（需要 jsdom；26 项，秒级）
JSDOM_PATH=<jsdom 安装目录> node scripts/page_probe_check.js
```

E2E 全部通过时退出码为 0，并自动清理临时目录；失败时保留目录并打印各服务日志尾部。

## 关键正确性设计

- **确定性幂等键**：每个成功任务生成 `event_id = <generation>:<task_id>:success`，
  作为 `report_events` 主键。worker 的 reporter 对传输错误 / 5xx 无限退避重试；
  收集端对已存在的 event_id 只累加 `dup_hits`，绝不重复计数。
- **暂停 = 入账闸门而非丢数**：暂停期间上报以 `applied=0` 持久化（暂存），
  所有指标与总数只统计 `applied=1`；恢复时在一个 `BEGIN IMMEDIATE` 事务中
  批量置为已入账。暂停开关本身存 `kv` 表，收集端重启后保持。
- **计数全部由事件表派生**：`thumbnail_success_total` 等没有易失的内存计数器，
  收集端重启后从 SQLite 已入账行继续算；worker / 脚本的任何补发都被幂等键挡住。
- **轮换语义**：`POST /rotate` 先 `Popen` 新代并注册，再对旧代 `SIGTERM`；
  worker 信号处理只置 `draining`，任务线程不再领新单，但会把在途任务（含延时
  任务）做完；随后等待 outbox 排空（带超时轮询 `unfinished_tasks`），发送
  `finalize(declared_success=本代渲染总数)` 后 `exit 0`。
- **补齐判定**：收集端快照对已退出代次计算
  `caught_up = (booked == declared_success and staged_count == 0)`；
  同时合并监管器 `/state` 的真实进程存活与退出码，页面同时展示
  「数据库状态」与「进程是否真的退出」。
- **代次 id 不复用**：监管器把 `next_seq` 持久化到 `worker-state/supervisor_state.json`，
  即使 worker 容器 / 监管器重启，新一代仍是 `gN+1`，不会与收集端历史代次主键冲突。
- **真实出图**：worker 用 Pillow 按任务 id 哈希生成配色与图形的 800×600 源图，
  再 `LANCZOS` 缩放到 192×144 存 JPEG 并 `verify()`；页面任务表直接展示这些
  缩略图，文件经收集端 `/thumbnails/` 提供。

## HTTP 接口与指标一览

| 方法 / 路径 | 说明 |
|---|---|
| `GET /` | 演练页（单文件原生 JS） |
| `GET /api/health` | 收集端健康 + 当前暂停状态 |
| `GET /api/state` | 页面全量快照：总数、暂存、任务计数、代次（含补齐/进程存活）、事件流、日志，并合并监管器状态 |
| `POST /api/tasks/dispatch` | 派发 `{kind: normal\|delayed, count?, work_seconds?}` |
| `GET /api/tasks/recent?limit=` | 最近任务（含缩略图 URL） |
| `POST /api/tasks/claim` | worker 原子领取最老 pending 任务 |
| `POST /api/tasks/complete` / `/fail` | 任务终态回写 |
| `POST /api/control/pause` | `{paused: true/false}`；恢复时返回 `applied_on_resume` |
| `POST /api/rotate` | 收集端代理监管器轮换 |
| `POST /api/probe/volume` | 检查出图卷：`{token?}`，返回 `state=match\|write_failed\|unreadable\|timeout`、`write`/`read` 细节与 `elapsed_ms` |
| `GET /api/probe/latest` | 最近一轮探测结果（含 token） |
| `POST /api/reports` | 幂等上报（返回 `accepted` / `duplicate` 及 `applied/staged`） |
| `POST /api/generations/register` · `/heartbeat` · `/finalize` | 代次注册 / 心跳 / 优雅退出清点 |
| `POST /api/debug/redeliver-last` | 页面按钮：经 HTTP 重放最近一条事件 |
| `GET /metrics` | Prometheus 文本（`thumbnail_success_total`、每代成功/暂存/自报最终量、进程存活、任务计数、暂停开关、重复命中、uptime） |
| `GET /thumbnails/<file>` | 缩略图静态文件 |

主要环境变量（均有默认值，见 `app/config.py`）：

| 变量 | 默认 | 用途 |
|---|---|---|
| `DATA_DIR` | `./data` | SQLite、缩略图、监管器状态的根目录（Compose 中为 `/data`） |
| `COLLECTOR_URL` | `http://127.0.0.1:8000` | worker / 监管器场景下访问收集端 |
| `SUPERVISOR_URL` | `http://127.0.0.1:8081` | 收集端调用轮换 |
| `SELF_URL` | `http://127.0.0.1:8000` | 页面幂等重放的自调用地址 |
| `WORKER_NAME` | `thumb-worker` | 所有代次共用的同名进程名 |
| `NORMAL_WORK_SECONDS` / `DELAYED_WORK_SECONDS` | `0.6` / `12.0` | 两类任务的模拟处理时长（渲染本身真实） |
| `WORKER_THREADS` | `2` | 每个代次的并发任务线程数 |
| `HEARTBEAT_INTERVAL` | `2.0` | 心跳间隔 |
| `PROBE_DIR` | `THUMB_DIR/.volume-probe` | 探测文件目录（必须位于两端各自挂载的缩略图卷上） |
| `PROBE_BUDGET` | `4.5` | 收集端单轮探测总预算（低于页面 5s 上限，按阶段截断） |
| `PROBE_TTL` / `PROBE_CLEAN_INTERVAL` | `10.0` / `1.0` | 监管器清理残留探测文件的阈值与扫描周期 |

## 检查出图卷（卷挂载自检）设计

- **谁写谁读**：收集端每轮生成唯一 token，调用监管器 `POST /probe/write`；监管器把
  `probe-<token>.bin` 写进 **自己挂载** 的 `THUMB_DIR/.volume-probe/`（先写 `.tmp`
  再 rename，避免读到半截文件），并在响应里回传落盘字节的 SHA-256。收集端随后只在
  **自己挂载** 的同名路径上轮询，按 token 文件逐字节比对，一致才算通过。
- **三种失败互不混淆**：`write_failed`（监管器自检发现挂载不可写 / 写请求失败 /
  写入后回读与请求字节不一致）、`unreadable`（监管器确认已写入，但收集端在本轮
  预算内看不到同名文件，或内容与请求字节不同）、`timeout`（监管器不可达或响应挂起，
  或在整个预算内无法确认）。页面文案分别对应“写入失败”“已写但读不到原内容”“探测超时”。
- **5 秒上限**：收集端内部预算 `PROBE_BUDGET=4.5s`（按能力检查/写入/读取分段截断），
  页面另有 `AbortController` 的 5000ms 硬上限；两者都到点会明确报超时，不会无限转圈。
- **迟到结果不替本轮作答**：每次点击生成新 token 并自增轮次号；页面只接受“轮次号 +
  token 都匹配当前轮”的响应，旧轮迟到的响应直接丢弃。收集端也强制要求先得到本轮
  `written` 确认才读取，预置/残留文件无法冒充通过。
- **收集端中途重启也不留文件**：监管器的清理线程每 `PROBE_CLEAN_INTERVAL`（默认 1s）
  扫掉超过 `PROBE_TTL`（默认 10s）的探测文件；收集端启动时清空自己挂载上的探测目录，
  并调用监管器 `POST /probe/reset` 立即清空写端；监管器自身启动时也先清一次。
- **不碰业务状态**：探测只新增控制日志一条（`volume_probe`），不读写 `tasks`、
  `generations`、`report_events`，也不占用 worker 的任务线程；因此在暂停、轮换、
  旧代排空期间点击都不会影响计数与出图。

## 本次交付的验证记录

在交付环境（Debian 12、Python 3.11.2、无 Docker 引擎套接字的沙箱容器）中实际执行：

- `tests/test_idempotency.py`：原有 **23 项断言全部通过**（幂等、暂停暂存、恢复补齐、
  旧代退出后迟到事件、队列原子领取、SQLite 持久化、Prometheus 文本）。
- `scripts/e2e_check.py`：**45 项检查全部通过、退出码 0**。真实拉起
  collector / supervisor / g1 / g2 进程并完成：3 个普通任务真实出图且可经
  HTTP 访问；重复上报不增总量；暂停冻结指标并暂存；2 个延时任务被 g1 在途持有；
  暂停中轮换 → g2 完成新普通任务、g1 做完延时活后 `exit 0` 且自报 5 件；
  恢复一次性补齐 4 条暂存、g1 `booked==declared==5`；全局 7 件与指标一致；
  旧代退出后重发其末事件为 duplicate；**收集端两次重启后总量续算为 7、重放 7 条
  事件全部 duplicate**；暂停状态跨重启保持；7 张 JPEG 均为 192×144。
- 本次新增“检查出图卷”后的追加验证（同一环境实测）：
  - `scripts/probe_e2e_check.py`：**39 项检查全部通过、退出码 0**，真实子进程 +
    刻意布置的挂载形态覆盖：同卷 `match`（100ms 级返回、W/C 路径均上报）；
    写端 `:ro`/权限不足 → `write_failed`（7ms）；两端不同可写卷 → `unreadable`
    （已写入但收集端读不到，进展到预算 4.5s 后返回，<5s）；监管器被停 → `write_failed`；
    监管器 TCP 挂起不应答 → `timeout`（约 0.2s，远低于 5s）；人为写入孤儿探测文件后
    重启收集端 → 探测目录被清空、重启后探测仍 `match`；`/api/probe/latest` 只保留
    最近一轮 token；探测前后成功计数/任务计数/代次与在途数均不变。
  - `tests/test_idempotency.py` 追加 9 项进程内断言（预置同名文件字节不一致判
    `unreadable`、监管器不可达判 `write_failed`、同卷真写读判 `match`、探测不改
    计数/任务/代次、latest token、清理探测文件），**全部通过**。
  - `scripts/e2e_check.py` 追加 4 项：完整轮换剧本结束后同卷探测 `match`、
    立即重试换新 token 仍 `match`、探测前后 `total_success` 与任务计数完全一致；
    现共 **49 项检查全部通过**。
  - `scripts/page_probe_check.js`（jsdom，26 项全部通过）：按钮存在与初始态、请求
    携带新 token、四种结论的徽标/原因/耗时渲染、**5 秒到点自动判超时且按钮立即可点**、
    快速连点两轮时旧轮迟到响应被丢弃而不覆盖新轮、失败后可立即重试并成功、
    探测后页面成功计数显示不变。
  - 三种 Compose 形态（默认 / `compose-mounts/readonly-writer.yml` /
    `compose-mounts/separate-volumes.yml`）均用 Docker Compose v2.32.4 的
    `config` 校验通过：只读形态渲染出 `/data/thumbnails: read_only: true`，
    不同卷形态渲染出 `collector-thumbs` 与 `thumbnails` 两个独立卷。
- `scripts/run_local.sh` + 手动冒烟：脚本拉起整套栈，页面 / API / 指标正常，
  经收集端触发轮换后 g1 优雅退出且 `caught_up=true`、g2 存活；
  `scripts/stop_local.sh` 验证可回收全部进程、释放 8000/8081 端口并清理 pid 文件
  （期间发现并修复了停止脚本 `set -u` 下的变量作用域问题）。
- 演练页内联 JS 通过 `node --check`；用 jsdom 注入模拟接口做了 **21/21**
  DOM 渲染与交互检查（首屏统计、代次「已退出/已补齐」徽标、缩略图节点、
  metrics 预览、暂停切换、重发 toast、无脚本错误）。
- 全部 Python 源码 `compileall` 通过；`docker-compose.yml` 经 PyYAML 解析结构正确，
  并用 Docker 官方 CLI 27.5.1 + Compose v2.32.4 执行
  `docker compose -f docker-compose.yml config --quiet` 校验：**VALID**，
  渲染出 `collector`、`worker` 两个服务（该步骤不需要守护进程）。

## 未完成 / 环境限制（如实说明）

- **未在本沙箱内实际 `docker compose up --build`**：该环境本身是一个容器，
  没有 Docker 守护进程 / `/var/run/docker.sock`，也无 root 安装引擎，因此无法
  构建镜像或启动 Compose 栈。Dockerfile 基于 `python:3.11-slim` + 预编译 Pillow
  wheel，Compose 的服务名、网络、环境变量、卷与健康检查均按本地已验证的同一套
  入口和契约编写，并通过了 `compose config` 校验（含新增的只读/不同卷两种
  overlay）；但镜像构建与容器网络内的端到端运行仍需在有 Docker 的宿主上执行一次
  （命令见上，预期与本地 E2E 同构）。三种挂载形态的行为已在本地用等效的
  “权限只读目录 / 两个不同目录”真实进程替代验证。
- 未做真实浏览器（Chrome/Firefox）截图级点击验证；页面逻辑用 jsdom 与语法检查
  覆盖，CSS 布局未在多浏览器下实测。
- 演练聚焦单收集端 + 单监管器 + 每代 2 线程的小规模剧本；未引入 Redis/消息队列，
  任务队列与去重存储用 SQLite 实现（足以支撑演练与单机演示，非高并发生产架构）。
- 代码与文档目前位于工作区 `thumbnail-rotation-demo/` 目录，**尚未 git commit**
  （按约定仅在被要求时提交）。
