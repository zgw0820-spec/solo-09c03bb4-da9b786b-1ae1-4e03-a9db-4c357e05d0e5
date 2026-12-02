# 厂区值班屏 · 设备状态查询代理

按设备号查询设备**在线状态**和**最近心跳**。FastAPI 实现的 HTTP 代理前置在两个
设备状态镜像（主 / 备）之前，做"主路优先、备路补发、统一时限、备路限额"的调度；
并提供**心跳传播探测 API**（`POST /probe`）：为预留测试设备发一条带递增序号的
心跳，并发回读主、备镜像的设备查询接口，分别度量"心跳发出 → 该镜像能查到本轮
序号"的耗时，支持重叠探测、被覆盖判定与单侧超时。

## 目录结构

```
proxy/            代理服务
  app.py          调度主逻辑（主路优先、补发、两路竞速、统一时限）+ /probe 等接口
  probe.py        心跳探测：递增序号、每镜像一笔回读闸门、两路独立判定与轮次留痕
  config.py       环境变量配置（正式查询 + 探测）
  limiter.py      备路全局在途名额（信号量）
mirror/
  app.py          设备状态镜像（主/备同一份代码，用 MIRROR_ROLE 区分角色），
                  内置慢回包/挂起/截断/错误码等故障注入，以及心跳接收、
                  延迟同步与序号单调保护（迟到旧心跳不覆盖新值）
scripts/
  run_local.sh    无 Docker 时本地直跑三个进程
  demo.sh         正式查询的慢回包、截断、限额演示请求
  probe_demo.sh   探测 API 演示：基础时延、重叠+覆盖、单侧超时、镜像旧心跳保护
  selftest.py     端到端自测（自动拉起三个进程并断言 43 项行为，含 T11–T19 探测）
Dockerfile
docker-compose.yml
requirements.txt
```

## 快速开始

### 方式一：Docker Compose（推荐）

```bash
docker compose up --build
# 代理：     http://localhost:8080
# 主镜像：   http://localhost:8001
# 备镜像：   http://localhost:8002
```

Compose 已为两台镜像分别设置心跳同步基线慢度：主镜像 `HEARTBEAT_SYNC_DELAY=0.2`
（快），备镜像 `HEARTBEAT_SYNC_DELAY=3.5`（慢）；代理默认观察时限
`PROBE_OBSERVATION_TIMEOUT=2.5`。因此启动后直接发一个空探测即可看到
"主路测得、备路超时"的单侧超时：

```bash
curl -sS -X POST http://localhost:8080/probe | python3 -m json.tool
```

另开终端跑完整探测演示（重叠探测、覆盖、单侧超时、旧心跳保护）：

```bash
bash scripts/probe_demo.sh
```

正式查询的故障/限额演示仍可用：

```bash
bash scripts/demo.sh                 # 默认打 http://127.0.0.1:8080
PROXY_BASE=http://localhost:8080 bash scripts/demo.sh
```

### 方式二：本地直跑（无需 Docker）

```bash
python3 -m venv --without-pip .venv          # 若系统 venv 缺 ensurepip
.venv/bin/python get-pip.py                   # 引导 pip（可联网时）
.venv/bin/pip install -r requirements.txt
bash scripts/run_local.sh                     # 代理 :8080、主 :8001、备 :8002
bash scripts/probe_demo.sh                     # 另开终端
```

## 接口

### 正式查询（原有能力）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/devices/{device_id}` | 查询设备状态，返回首个收齐完整 200 JSON 的镜像结果 |
| GET | `/health` | 代理健康检查，含备路名额与探测闸门实时状态 |
| GET | `/_internal/traces` | 最近 50 次正式请求的调度轨迹（走了哪条路、补发原因） |

成功响应头：

- `X-Upstream: primary | backup` —— 实际由哪条路返回
- `X-Proxy-Elapsed-Ms` —— 代理从接单到返回的耗时

返回体示例：

```json
{
  "device_id": "dev-1001",
  "online": true,
  "last_heartbeat": "2026-12-01T08:30:00Z",
  "heartbeat_seq": 0,
  "mirror": "primary",
  "served_by": "primary-mirror"
}
```

两路在总时限内都没有完整结果时返回 `504`，并附带两路失败原因的 `trace`。

### 心跳传播探测（新增）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/probe` | 发起一轮探测：发递增序号心跳并回读两台镜像，返回两路判定与耗时 |
| GET | `/probe/status` | 探测子系统状态：当前序号、活动轮次、每镜像回读闸门统计 |
| GET | `/_internal/probes` | 最近 50 轮探测的完整判定记录（最新在前） |
| POST | `http://<mirror>:8000/heartbeats/{device_id}?seq=<n>` | 镜像侧心跳接入（代理内部调用，也可直连演示） |
| GET | `http://<mirror>:8000/_internal/heartbeats` | 镜像心跳存储/同步管道统计（接收、提交、丢弃旧序号数） |

#### `POST /probe` 请求参数

JSON body 与同名 query 参数均可（query 优先级更高）；所有字段可选：

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `observation_timeout` | `PROBE_OBSERVATION_TIMEOUT`（代码默认 5.0，Compose 设 2.5） | 观察时限（秒），**每路从自己的心跳发出时刻起算**；合法范围 `[0.05, 30]` |
| `device_id` | `PROBE_DEVICE_ID`=`dev-probe` | 预留测试设备；限 1–64 位字母数字及 `_.:-` 且以字母数字开头 |
| `sync_delay` | 镜像环境基线 | 两路镜像心跳同步延迟的单次覆盖（秒） |
| `primary_sync_delay` | 同上 | 只覆盖主镜像同步延迟（作为 `primary_sync_delay` 查询参数转发） |
| `backup_sync_delay` | 同上 | 只覆盖备镜像同步延迟 |

非法时限 / 设备号 / 数字参数 / 延迟超出 `[0,60]` 返回 `400`，且不创建轮次。

#### 响应（HTTP 始终 200，逐路判定在 `paths` 中）

```json
{
  "round_id": "probe-000001",
  "seq": 1,
  "device_id": "dev-probe",
  "observation_timeout_s": 4.0,
  "started_at": "2026-12-02T02:28:14.063194+00:00",
  "sync_delay_s": {"primary": 0.3, "backup": 0.9},
  "paths": {
    "primary": {
      "mirror": "primary",
      "verdict": "measured",
      "elapsed_ms": 356.0,
      "observed_seq": 1,
      "attempts": 4,
      "heartbeat": {"http_status": 202, "ack_ms": 42.0, "sync_delay_s": 0.3},
      "last_heartbeat": "2026-12-02T02:28:14.403277+00:00",
      "served_by": "primary-mirror"
    },
    "backup": {
      "mirror": "backup",
      "verdict": "measured",
      "elapsed_ms": 944.0,
      "observed_seq": 1,
      "attempts": 10
    }
  },
  "elapsed_ms": 968.0,
  "summary": {"measured": ["primary", "backup"], "overwritten": [], "timeout": [], "error": []}
}
```

响应头另带 `X-Probe-Round`、`X-Probe-Seq`、
`X-Probe-Primary-Verdict`、`X-Probe-Backup-Verdict`、`X-Proxy-Elapsed-Ms`。

每路 `verdict` 取值：

| verdict | 含义 |
| --- | --- |
| `measured` | 时限内**首次收齐** `heartbeat_seq == 本轮 seq` 的有效 200 JSON；`elapsed_ms` 即该路从心跳发出到命中的耗时 |
| `overwritten` | 回读时**先读到更大序号**（说明本轮已被更新的重叠轮覆盖）；`observed_seq` 为看到的更大序号，同样记录判定耗时 |
| `timeout` | 时限到期仍未判定；`reason` 为 `observation_deadline`（轮询到点）或 `readback_slot_busy`（在该镜像回读闸门上排队到时限） |
| `error` | 心跳本身 POST 失败 / 非 202 等发送侧故障（与超时区分，便于排障） |

一路超时或被覆盖**不影响另一路**：同一响应里保留另一路测得的结果。

#### 并发与计时规则（与需求逐条对应）

1. **递增序号**：代理进程内单调递增（`PROBE_SEQ_START` 起），每轮一个 `seq`，
   同一条心跳（同序号）并发发给主、备镜像。
2. **重叠轮次**：`POST /probe` 是异步处理的，上一轮未返回时即可发起新一轮；
   每个请求独立分配轮次与序号，互不阻塞。
3. **每镜像至多一笔探测回读**：代理为每台镜像各设一个容量 1 的回读闸门
   （`proxy/probe.py:ReadbackGate`）。重叠轮中后一轮对同一镜像的回读在闸门外
   排队，采样 `GET /probe/status` 可看到某镜像 `inflight=1, waiting=1`，
   而 `max_inflight` 恒为 1。
4. **两路互不等待**：主、备是两个独立闸门、两个并发路径任务，各自发心跳、
   各自计时、各自判定；主路慢/超时不会拖住备路。
5. **正式查询照常**：探测闸门只保护 `/probe` 的回读轮询；普通
   `GET /devices/{id}` 完全不经过探测闸门，探测在途时正式查询仍秒回主路
   （自测 T14 断言）。
6. **计时起点与判定**：每路计时从**本路心跳 POST 发出前**的单调时钟开始；
   只有完整可解析的 200 JSON 且 `heartbeat_seq` 符合条件才作数（单次回读的
   超时/断连/坏 JSON 只记 `last_read_error` 并继续轮询）；命中本序号记耗时，
   先看到更大序号记 `overwritten`，到期未判定记 `timeout`。闸门排队时间
   计入该路观察窗口。
7. **镜像保留较新值**：镜像收到心跳后先进入带延迟的同步任务，**提交到查询
   视图时**再做一次序号比较——`seq <= 已提交序号` 的旧心跳（包括延迟任务
   晚于新心跳结束的"迟到旧心跳"和重复序号）一律丢弃，`stale_dropped` 计数
   递增，查询接口始终返回较新值。

## 可直接试跑的 API 请求

### 场景 A：重叠探测 + 覆盖判定（推荐用 `scripts/probe_demo.sh` 第 2 节）

对 Compose（`http://localhost:8080`）或本地直跑（`http://127.0.0.1:8080`）：

```bash
# 轮 A（seq=N）：主镜像心跳同步单次调慢到 3s，备路 0.3s
curl -sS -X POST http://localhost:8080/probe -H 'Content-Type: application/json' \
  -d '{"observation_timeout":6,"primary_sync_delay":3.0,"backup_sync_delay":0.3}' &

# 0.5s 后发起轮 B（seq=N+1）：两路同步都只要 0.3s
sleep 0.5
curl -sS -X POST http://localhost:8080/probe -H 'Content-Type: application/json' \
  -d '{"observation_timeout":6,"primary_sync_delay":0.3,"backup_sync_delay":0.3}'

# 重叠窗口里观察闸门（会看到主镜像 inflight=1、B 轮 waiting=1）
curl -sS http://localhost:8080/probe/status | python3 -m json.tool
```

预期：A 轮 `paths.primary.verdict="overwritten"`、`observed_seq` 等于 B 的序号；
A 轮备路 `measured` 到 A 自己的序号；B 轮两路均 `measured`。

### 场景 B：单侧超时（另一路结果保留）

```bash
curl -sS -X POST 'http://localhost:8080/probe?observation_timeout=2' \
  -H 'Content-Type: application/json' \
  -d '{"primary_sync_delay":0.2,"backup_sync_delay":6}' \
  | python3 -m json.tool
```

预期：`primary.verdict="measured"`、`elapsed_ms` 约 200–500；
`backup.verdict="timeout"`、`reason="observation_deadline"`、`elapsed_ms≈2000`，
响应中主路结果完整保留。

不带任何参数时，Compose 的环境基线（主 0.2s / 备 3.5s，观察时限 2.5s）
也会复现单侧超时：

```bash
curl -sS -X POST http://localhost:8080/probe | python3 -m json.tool
```

### 场景 C：镜像侧迟到旧心跳保护（直连镜像）

```bash
# 旧序号 9101 延迟 1.2s 才同步；新序号 9102 延迟 0.2s
curl -sS -X POST 'http://localhost:8001/heartbeats/dev-stale-demo?seq=9101&primary_sync_delay=1.2'
curl -sS -X POST 'http://localhost:8001/heartbeats/dev-stale-demo?seq=9102&primary_sync_delay=0.2'
sleep 1.6
curl -sS http://localhost:8001/devices/dev-stale-demo        # heartbeat_seq 必须是 9102
curl -sS http://localhost:8001/_internal/heartbeats         # stale_dropped >= 1
```

## 正式查询调度策略（与需求逐条对应）

1. **先查主镜像**：每个 GET 立即向主镜像发起回源。
2. **满足条件才补发备路（每请求最多一次）**：
   - 主路报错（连接错误、非 200、正文截断、JSON 解析失败等），或
   - 超过主路等待窗口 `PROXY_PRIMARY_WAIT` 主路仍未收完，
   - 且备路还有在途名额时，向备镜像补发一次。
3. **完整性判定**：只有**完整收齐且能解析的 HTTP 200 JSON** 才算成功。
   响应头先到但正文挂起、正文中途截断、非 200、JSON 不合法都判定该路失败。
   两路竞速，谁先给出完整成功结果就返回谁。
4. **统一时限**：两路共用一个从**接单时刻**起算的 deadline
   （`PROXY_TOTAL_TIMEOUT`），每次回源的 HTTP 超时取该路剩余时间。
   到期仍无完整结果即返回 `504`，并取消仍在途的回源。
5. **备路全局在途上限**：`PROXY_BACKUP_MAX_INFLIGHT` 是进程级信号量，
   所有请求共享。名额在**本地回源结束**（成功 / 失败 / 被取消）后才释放——
   即使客户端已经从主路拿到结果，已在途的备路仍会跑完（或到统一时限被取消），
   期间名额不释放。名额耗尽时新的补发请求排队，但**主路完全不受影响**。

> 实现要点：竞速等待使用 `asyncio.wait(..., return_when=FIRST_COMPLETED)`。
> 默认的 `ALL_COMPLETED` 会等齐两路，导致备路即使先收完也要陪主路等到超时。

## 配置（环境变量）

### 代理 `proxy/`

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PROXY_TOTAL_TIMEOUT` | `3.0` | 正式查询两路共用、接单起算的总时限（秒） |
| `PROXY_PRIMARY_WAIT` | `1.0` | 主路等待窗口（秒），超时未收完即补发备路 |
| `PROXY_BACKUP_MAX_INFLIGHT` | `2` | 备路全局在途名额上限 |
| `PROXY_UPSTREAM_HTTP_TIMEOUT` | `10.0` | 单次正式回源 HTTP 超时上限（实际取剩余时限） |
| `PRIMARY_URL` | `http://primary:8000` | 主镜像地址（本地直跑默认 `http://127.0.0.1:8001`） |
| `BACKUP_URL` | `http://backup:8000` | 备镜像地址（本地直跑默认 `http://127.0.0.1:8002`） |
| `PROBE_DEVICE_ID` | `dev-probe` | 探测预留测试设备号 |
| `PROBE_OBSERVATION_TIMEOUT` | `5.0` | 探测默认观察时限（秒；Compose 设 `2.5`） |
| `PROBE_MIN_OBSERVATION_TIMEOUT` / `PROBE_MAX_OBSERVATION_TIMEOUT` | `0.05` / `30.0` | 观察时限合法区间 |
| `PROBE_POLL_INTERVAL` | `0.1` | 探测回读轮询间隔（秒） |
| `PROBE_READ_HTTP_TIMEOUT` | `2.0` | 单次探测回读 HTTP 超时上限（实际取剩余窗口） |
| `PROBE_HEARTBEAT_HTTP_TIMEOUT` | `5.0` | 心跳 POST 到镜像的 HTTP 超时 |
| `PROBE_SEQ_START` | `1` | 探测序号起始值（进程内单调递增） |
| `PROBE_ROUNDS_MAX` | `50` | `/_internal/probes` 保留轮次条数 |

### 镜像 `mirror/`（主/备同一份代码，按 `MIRROR_ROLE` 区分）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `MIRROR_ROLE` | `mirror` | 角色：`primary` / `backup`，决定角色前缀故障/延迟参数归属 |
| `SERVICE_NAME` | 同 `MIRROR_ROLE` | 响应里的 `served_by` |
| `HEARTBEAT_SYNC_DELAY` | `0` | 心跳同步管道基线延迟（秒）；Compose 中主 `0.2`、备 `3.5`，可分别调慢 |
| `MIRROR_MAX_SYNC_DELAY` | `60` | 单次同步延迟参数上限（秒） |

## 镜像故障注入参数（正式查询演示/自测用）

镜像支持通过查询参数模拟异常，分**通用名**（`delay` 等，同时作用于两路）和
**角色前缀名**（`primary_delay` / `backup_delay` 等，只作用于对应角色）。
一旦请求里出现角色前缀参数，就按角色严格隔离，通用名不再回退，避免故障参数
从主路漏到备路。心跳同步延迟同理：`sync_delay` 为通用覆盖，
`primary_sync_delay` / `backup_sync_delay` 为角色级覆盖。

| 参数 | 作用 |
| --- | --- |
| `delay=<秒>` / `{role}_delay` | 延迟后才响应（慢回包） |
| `hang=<秒>` / `{role}_hang` | 先回响应头，正文挂起（测试"头先到不算成功"） |
| `truncate=1` / `{role}_truncate=1` | 发半截 JSON 后断开连接（测试截断） |
| `status=<码>` / `{role}_status` | 返回非 200 |
| `sync_delay=<秒>` / `{role}_sync_delay` | 心跳到达后延迟多少秒才提交到设备查询视图 |

## 自测

```bash
.venv/bin/python scripts/selftest.py
```

自动拉起主/备镜像和代理（随机本地端口），断言 **43 项**行为，全部通过。
覆盖：

- 正式查询 T1–T10（17 项断言）：正常走主路、慢回包补发、主路报错补发、
  正文截断、只回响应头挂起、两路截断超时、备路限额与排队、名额在客户端拿到
  结果后仍占用到回源结束、名额耗尽不影响主路、调度轨迹。
- 探测 T11–T19（26 项断言）：
  - T11 基础轮：初始序号 0、首轮 seq=1、主/备按 0.3s/0.9s 延迟分别测得
    ~312ms/~924ms 且耗时差符合延迟差、两台镜像查询接口回读到序号；
  - T12 单侧超时：主路 0.2s 测得（seq=2），备路 1.2s 观察窗到期
    `timeout`（末次看到 seq=1），响应摘要保留主路；整轮墙钟≈观察时限；
  - T13 重叠：A(seq=3) 慢主路 + 0.5s 后 B(seq=4) 双快；A 主路
    `overwritten` 且 `observed_seq=4`（~825ms），A 备路独立测得 seq=3，
    B 两路均测得 seq=4；16 次闸门采样 `inflight` 最大为 1，高水位 ≤1，
    并观测到主闸门占用；
  - T14 长探测在途时正式查询 `/devices/dev-during-probe` 仍 200 走主路、
    0.01s 返回；慢同步长探测两路均超时；
  - T15 镜像旧心跳保护：延迟乱序（9001/1.0s 与 9002/0.1s）后查询为 9002、
    `stale_dropped` 增长；新值 9003 提交后迟到的重复 9002 被丢弃；
    备镜像 `backup_sync_delay` 角色参数与保护同样生效（7002）；
  - T16 `/probe/status` 与 `/_internal/probes` 的序号、轮次、闸门统计一致；
  - T17 非法 `observation_timeout=-1`、`observation_timeout=0.001`（低于下限）、
    `device_id=../etc`、`observation_timeout=abc`、`backup_sync_delay=999`
    均 400 且不建轮次；
  - T18 纯 query 参数形式的探测请求（curl 友好）两路 measured；
  - T19 闸门排队边界：A 轮主路占着主镜像回读闸门满 2s 观察窗，0.3s 后 B 轮
    用独立设备、1s 窗口发起，其主路在闸门上排队到时限判
    `timeout / readback_slot_busy`；B 备路走独立闸门照常 measured；
    A 轮主路自身到期 timeout、备路 measured。

## 演示脚本覆盖的场景

`scripts/demo.sh`（正式查询）：

- 正常请求走主路，不补发；
- 主路慢到超过总时限 → 超窗口补发备路 → 走备路；
- 主路 503 → 立即补发备路；
- 主路正文截断 → 不算成功 → 走备路；
- 两路只回响应头 / 两路截断 → 统一时限到期 → 504；
- 并发 3 个慢请求：备路在途达到上限 2、第 3 个排队，结束后名额全部释放；
- 备路名额占满时，主路正常请求不受影响、秒回成功。

`scripts/probe_demo.sh`（心跳探测，`PROXY_BASE` / `PRIMARY_DIRECT` /
`BACKUP_DIRECT` 可覆盖地址）：

- 第 1 节：4s 观察窗、主 0.3s / 备 0.9s 同步，两路分别测得 ~0.3s / ~0.9s；
- 第 2 节：重叠两轮，实时采样闸门，抓到 `inflight=1, waiting=1` 的同镜像
  排队；A 主路被 B 的新序号覆盖、A 备路正常测得、B 两路命中；
- 第 3 节：2s 观察窗 + 备路 6s 同步 → 主路测得 ~0.2s、备路 2s 超时；
- 第 4 节：直连主镜像验证迟到旧心跳（9101）被序号守卫丢弃、查询保持 9102；
- 第 5 节：`/_internal/probes` 四轮判定留痕。
