"""端到端自测：本地拉起主/备镜像和代理，逐条验证代理语义。

用法：.venv/bin/python scripts/selftest.py
覆盖：
  T1 正常走主路、不补发
  T2 主路慢 -> 超窗口补发 -> 走备路
  T3 主路 503 报错 -> 立即补发 -> 走备路
  T4 主路正文截断 -> 不算成功 -> 走备路
  T5 两路只回响应头正文挂起 -> 总时限 504
  T6 两路截断 -> 504
  T7 备路限额：并发 3 个请求，在途上限 2、第 3 个排队，结束后名额释放
  T8 客户端已拿主路结果后，备路名额仍占用到本地回源结束才释放
  T9 名额用完时主路照常工作
  T10 调度轨迹记录补发原因
  T11 探测 API 基础轮：递增序号、两路按同步延迟分别测得耗时、镜像可回读
  T12 单侧超时：主路 measured 保留、备路观察时限到期 timeout
  T13 重叠探测：序号连续、A 主路被 B 更大序号覆盖、两路独立、每镜像回读闸门<=1
  T14 探测在途不影响正式查询（照常走主路秒回）
  T15 镜像迟到旧心跳保护（延迟乱序 / 迟到重复序号 / 备镜像角色参数）
  T16 探测状态与 /_internal/probes 留痕一致
  T17 探测入参校验（非法时限/设备号/参数/延迟 -> 400 且不建轮次）
  T18 纯 query 参数形式的探测请求可用
  T19 同镜像回读闸门排队边界：后一轮同镜像回读排队到时限判 slot_busy，
       另一镜像闸门独立不受影响
"""
from __future__ import annotations

import asyncio
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
TOTAL_TIMEOUT = 3.0
PRIMARY_WAIT = 1.0
MAX_INFLIGHT = 2


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Harness:
    def __init__(self) -> None:
        self.p_primary = free_port()
        self.p_backup = free_port()
        self.p_proxy = free_port()
        self.procs: list[subprocess.Popen] = []
        self.logs: list[tuple[str, Path]] = []
        self.tmp = Path("/tmp/proxy-selftest")
        self.tmp.mkdir(exist_ok=True)

    def _spawn(self, name: str, env: dict, port: int, app: str) -> None:
        log = self.tmp / f"{name}.log"
        fh = log.open("w")
        proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", app,
             "--host", "127.0.0.1", "--port", str(port)],
            cwd=ROOT, env={**__import__("os").environ, **env},
            stdout=fh, stderr=subprocess.STDOUT,
        )
        self.procs.append(proc)
        self.logs.append((name, log))

    def start(self) -> None:
        self._spawn("primary", {
            "MIRROR_ROLE": "primary", "SERVICE_NAME": "primary-mirror",
        }, self.p_primary, "mirror.app:app")
        self._spawn("backup", {
            "MIRROR_ROLE": "backup", "SERVICE_NAME": "backup-mirror",
        }, self.p_backup, "mirror.app:app")
        self._spawn("proxy", {
            "PRIMARY_URL": f"http://127.0.0.1:{self.p_primary}",
            "BACKUP_URL": f"http://127.0.0.1:{self.p_backup}",
            "PROXY_TOTAL_TIMEOUT": str(TOTAL_TIMEOUT),
            "PROXY_PRIMARY_WAIT": str(PRIMARY_WAIT),
            "PROXY_BACKUP_MAX_INFLIGHT": str(MAX_INFLIGHT),
        }, self.p_proxy, "proxy.app:app")
        self._wait_health(f"http://127.0.0.1:{self.p_primary}/health")
        self._wait_health(f"http://127.0.0.1:{self.p_backup}/health")
        self._wait_health(f"http://127.0.0.1:{self.p_proxy}/health")

    @staticmethod
    def _wait_health(url: str, timeout: float = 15.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                r = httpx.get(url, timeout=1.0)
                if r.status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(0.2)
        raise RuntimeError(f"service not healthy: {url}")

    def stop(self) -> None:
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()

    def dump_logs(self) -> None:
        for name, log in self.logs:
            print(f"----- {name} log ({log}) -----")
            print(log.read_text()[-2000:])


RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    RESULTS.append((name, cond, detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")


async def main() -> int:
    h = Harness()
    try:
        h.start()
        base = f"http://127.0.0.1:{h.p_proxy}"
        async with httpx.AsyncClient(base_url=base, timeout=12.0) as c:
            # T1 正常走主路
            t0 = time.time()
            r = await c.get("/devices/dev-1001")
            el = time.time() - t0
            check("T1 正常请求 200 且走主路",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "primary"
                  and r.json().get("mirror") == "primary"
                  and "last_heartbeat" in r.json() and "online" in r.json(),
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')} elapsed={el:.2f}s")

            # T2 主路慢到超过总时限（必败）-> 超窗口补发备路 -> 走备路
            t0 = time.time()
            r = await c.get("/devices/dev-1002", params={
                "primary_delay": 5,
                "backup_delay": 0,       # 备路参数显式给出，角色隔离下不继承主路参数
            })
            el = time.time() - t0
            check("T2 主路超时未收完 -> 超窗口补发并走备路",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "backup"
                  and r.json().get("mirror") == "backup"
                  and PRIMARY_WAIT - 0.2 < el < TOTAL_TIMEOUT,
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')} elapsed={el:.2f}s")

            # T3 主路 503
            r = await c.get("/devices/dev-1003", params={"primary_status": 503})
            check("T3 主路报错 -> 补发备路成功",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "backup",
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')}")

            # T4 主路截断
            r = await c.get("/devices/dev-1004", params={"primary_truncate": 1})
            check("T4 主路正文截断 -> 补发备路成功",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "backup",
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')}")

            # T5 两路 hang（只回响应头）
            t0 = time.time()
            r = await c.get("/devices/dev-1005",
                            params={"primary_hang": 5, "backup_hang": 5})
            el = time.time() - t0
            check("T5 响应头先到正文挂起 -> 总时限 504",
                  r.status_code == 504
                  and TOTAL_TIMEOUT - 0.3 < el < TOTAL_TIMEOUT + 0.8,
                  f"code={r.status_code} elapsed={el:.2f}s")

            # T6 两路截断（注意通用 truncate 会同时作用于两路）
            t0 = time.time()
            r = await c.get("/devices/dev-1006", params={"truncate": 1})
            el = time.time() - t0
            # 两路都确定失败时立即 504，不必空等到总时限
            check("T6 两路截断/不完整 -> 504",
                  r.status_code == 504 and el < TOTAL_TIMEOUT + 0.8,
                  f"code={r.status_code} elapsed={el:.2f}s")

            # T7 限额：并发 3 个主路慢请求；备路补发后较快收完
            # （用角色前缀参数，避免通用参数串扰）
            saw_inflight_limit = False
            saw_waiting = False

            async def one(i: int) -> httpx.Response:
                return await c.get(f"/devices/dev-lim-{i}", params={
                    "primary_delay": 2.5, "backup_delay": 0.7,
                })

            tasks = [asyncio.create_task(one(i)) for i in range(3)]
            for _ in range(40):
                await asyncio.sleep(0.08)
                s = (await c.get("/health")).json()["backup_limiter"]
                if s["inflight"] == MAX_INFLIGHT:
                    saw_inflight_limit = True
                if s["waiting"] >= 1:
                    saw_waiting = True
            rs = await asyncio.gather(*tasks)
            check("T7a 并发 3 请求全部成功",
                  all(x.status_code == 200 for x in rs),
                  f"codes={[x.status_code for x in rs]}")
            check("T7b 备路在途达到上限 2", saw_inflight_limit)
            check("T7c 第 3 个补发请求排队等名额", saw_waiting)
            await asyncio.sleep(0.3)
            s = (await c.get("/health")).json()["backup_limiter"]
            check("T7d 回源结束后名额全部释放",
                  s["inflight"] == 0 and s["waiting"] == 0, str(s))

            # T8 主路先返回后，备路名额仍占用（角色前缀参数，互不串扰）
            async def t8() -> httpx.Response:
                return await c.get("/devices/dev-t8", params={
                    "primary_delay": 1.3,   # 主路 1.3s 收完
                    "backup_hang": 5,       # 备路补发后正文挂起，名额长期占用
                })
            task = asyncio.create_task(t8())
            # 主路约 1.3s 返回后立刻采样；多次轮询避免采样点晚于备路被取消
            s_held = None
            while not task.done():
                await asyncio.sleep(0.03)
                s = (await c.get("/health")).json()["backup_limiter"]
                if s["inflight"] >= 1:
                    s_held = s
            r = task.result()
            if s_held is None:
                s_held = (await c.get("/health")).json()["backup_limiter"]
            check("T8a 客户端拿到主路结果",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "primary",
                  f"upstream={r.headers.get('x-upstream')}")
            check("T8b 主路返回后备路名额仍占用（回源未结束不释放）",
                  s_held["inflight"] == 1, str(s_held))
            # 备路 hang 到总时限被取消后才释放
            await asyncio.sleep(2.2)
            s_rel = (await c.get("/health")).json()["backup_limiter"]
            check("T8c 备路本地回源结束（超时取消）后名额释放",
                  s_rel["inflight"] == 0, str(s_rel))

            # T9 名额用完时主路照常
            async def hold(i: int) -> httpx.Response:
                return await c.get(f"/devices/dev-hold-{i}", params={
                    "primary_delay": 4, "backup_hang": 4,
                })
            holds = [asyncio.create_task(hold(i)) for i in range(2)]
            await asyncio.sleep(1.3)
            s_full = (await c.get("/health")).json()["backup_limiter"]
            r = await c.get("/devices/dev-1007")
            check("T9a 备路名额被占满", s_full["inflight"] == 2, str(s_full))
            check("T9b 名额耗尽不影响主路，正常请求秒回成功",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "primary",
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')}")
            hres = await asyncio.gather(*holds)
            check("T9c 占名额请求最终 504",
                  all(x.status_code == 504 for x in hres),
                  f"codes={[x.status_code for x in hres]}")

            # 轨迹检查
            tr = (await c.get("/_internal/traces")).json()
            reasons = {
                (t.get("backup") or {}).get("reason")
                for t in tr["traces"] if t.get("backup")
            }
            check("T10 轨迹记录补发原因",
                  "primary_wait_exceeded" in reasons
                  and "primary_error" in reasons, str(sorted(x for x in reasons if x)))

            # ============ 心跳传播探测（POST /probe）============
            hp = f"http://127.0.0.1:{h.p_primary}"
            hb = f"http://127.0.0.1:{h.p_backup}"

            # T11 基础探测：全新代理序号从 0 起，首轮 seq=1；两路按各自
            # 同步延迟测得不同耗时，镜像查询接口可回读到该序号。
            pstatus0 = (await c.get("/probe/status")).json()
            check("T11a 探测初始 seq=0 且双闸门限额为 1",
                  pstatus0["seq"] == 0
                  and all(g["limit"] == 1 for g in pstatus0["gates"].values()),
                  str({k: v["limit"] for k, v in pstatus0["gates"].items()}))

            r = await c.post("/probe", json={
                "observation_timeout": 4.0,
                "primary_sync_delay": 0.3,
                "backup_sync_delay": 0.9,
            }, timeout=15)
            j1 = r.json()
            pp, pb = j1["paths"]["primary"], j1["paths"]["backup"]
            check("T11b 首轮探测 200 且分配 seq=1",
                  r.status_code == 200 and j1.get("seq") == 1,
                  f"code={r.status_code} body={r.text[:200]}")
            check("T11c 主路 measured，耗时对应 0.3s 同步量级",
                  pp["verdict"] == "measured" and pp["observed_seq"] == 1
                  and pp["elapsed_ms"] is not None and 200 <= pp["elapsed_ms"] <= 1500,
                  f"primary={pp['verdict']} {pp['elapsed_ms']}ms attempts={pp['attempts']}")
            check("T11d 备路 measured 且耗时显著大于主路（0.9s vs 0.3s）",
                  pb["verdict"] == "measured" and pb["observed_seq"] == 1
                  and pb["elapsed_ms"] is not None
                  and 700 <= pb["elapsed_ms"] <= 2500
                  and pb["elapsed_ms"] > (pp["elapsed_ms"] or 0) + 200,
                  f"backup={pb['verdict']} {pb['elapsed_ms']}ms vs "
                  f"primary={pp['elapsed_ms']}ms")
            mp = (await c.get(f"{hp}/devices/dev-probe")).json()
            mb = (await c.get(f"{hb}/devices/dev-probe")).json()
            check("T11e 两台镜像设备查询接口均回读到序号 1",
                  mp.get("heartbeat_seq") == 1 and mb.get("heartbeat_seq") == 1,
                  f"primary_seq={mp.get('heartbeat_seq')} "
                  f"backup_seq={mb.get('heartbeat_seq')}")

            # T12 单侧超时：主 0.2s 同步完成，备 5s 才同步、观察时限 1.2s。
            t0 = time.time()
            r = await c.post("/probe", json={
                "observation_timeout": 1.2,
                "primary_sync_delay": 0.2,
                "backup_sync_delay": 5.0,
            }, timeout=15)
            wall = time.time() - t0
            j2 = r.json()
            pp2, pb2 = j2["paths"]["primary"], j2["paths"]["backup"]
            check("T12a 单侧超时场景主路仍 measured（seq=2）",
                  r.status_code == 200 and pp2["verdict"] == "measured"
                  and pp2["observed_seq"] == 2 and pp2["elapsed_ms"] < 1500,
                  f"primary={pp2['verdict']} {pp2['elapsed_ms']}ms")
            check("T12b 备路到期 timeout 且响应保留主路结果",
                  pb2["verdict"] == "timeout"
                  and pb2["reason"] == "observation_deadline"
                  and pb2["elapsed_ms"] is not None
                  and 1000 <= pb2["elapsed_ms"] <= 2000
                  and j2["summary"].get("timeout") == ["backup"]
                  and j2["summary"].get("measured") == ["primary"],
                  f"backup={pb2['verdict']} {pb2['elapsed_ms']}ms "
                  f"reason={pb2['reason']} last_seq={pb2['last_observed_seq']} "
                  f"summary={j2['summary']}")
            check("T12c 整轮墙钟≈观察时限，不陪慢路空等",
                  1.0 < wall < 2.5, f"wall={wall:.2f}s")

            # T13 重叠探测：A 轮主镜像慢同步（2.5s），0.5s 后发起 B 轮
            # （新序号、双路快）。A 主路应先读到 B 的更大序号 -> overwritten；
            # 用采样器验证每镜像回读闸门 inflight 恒 <=1。
            sampler_stop = asyncio.Event()
            gate_samples: list[dict] = []

            async def sample_gates() -> None:
                while not sampler_stop.is_set():
                    try:
                        s = await c.get("/probe/status", timeout=3.0)
                        gate_samples.append(s.json()["gates"])
                    except Exception:  # noqa: BLE001
                        pass
                    await asyncio.sleep(0.05)

            sampler = asyncio.create_task(sample_gates())
            t_a = asyncio.create_task(c.post("/probe", json={
                "observation_timeout": 5.0,
                "primary_sync_delay": 2.5,
                "backup_sync_delay": 0.3,
            }, timeout=20))
            await asyncio.sleep(0.5)
            t_b = asyncio.create_task(c.post("/probe", json={
                "observation_timeout": 5.0,
                "primary_sync_delay": 0.3,
                "backup_sync_delay": 0.3,
            }, timeout=20))
            r_a = await t_a
            r_b = await t_b
            sampler_stop.set()
            await sampler

            j_a, j_b = r_a.json(), r_b.json()
            seq_a, seq_b = j_a["seq"], j_b["seq"]
            pa_a, pb_a = j_a["paths"]["primary"], j_a["paths"]["backup"]
            pa_b, pb_b = j_b["paths"]["primary"], j_b["paths"]["backup"]
            check("T13a 重叠两轮均 200 且序号连续递增",
                  r_a.status_code == 200 and r_b.status_code == 200
                  and seq_b == seq_a + 1,
                  f"seqA={seq_a} seqB={seq_b} codes={r_a.status_code},{r_b.status_code}")
            check("T13b A 主路先读到 B 的更大序号 -> overwritten",
                  pa_a["verdict"] == "overwritten"
                  and pa_a["observed_seq"] == seq_b
                  and pa_a["elapsed_ms"] is not None
                  and pa_a["elapsed_ms"] < 2000,
                  f"A-primary={pa_a['verdict']} observed={pa_a['observed_seq']} "
                  f"elapsed={pa_a['elapsed_ms']}ms reason={pa_a['reason']}")
            check("T13c A 备路独立测得本轮序号（两路互不等待）",
                  pb_a["verdict"] == "measured" and pb_a["observed_seq"] == seq_a,
                  f"A-backup={pb_a['verdict']} {pb_a['elapsed_ms']}ms")
            check("T13d B 两路均测得新序号",
                  pa_b["verdict"] == "measured" and pa_b["observed_seq"] == seq_b
                  and pb_b["verdict"] == "measured" and pb_b["observed_seq"] == seq_b,
                  f"B-primary={pa_b['verdict']}/{pa_b['elapsed_ms']}ms "
                  f"B-backup={pb_b['verdict']}/{pb_b['elapsed_ms']}ms")
            max_seen = {"primary": 0, "backup": 0}
            saw_busy = {"primary": False, "backup": False}
            for gs in gate_samples:
                for role in ("primary", "backup"):
                    max_seen[role] = max(max_seen[role], gs[role]["inflight"])
                    if gs[role]["inflight"] == 1:
                        saw_busy[role] = True
            st = (await c.get("/probe/status")).json()
            check("T13e 采样与高水位均表明每镜像同时至多一笔探测回读",
                  all(m <= 1 for m in max_seen.values())
                  and all(g["max_inflight"] <= 1 for g in st["gates"].values()),
                  f"max_seen={max_seen} highwater="
                  f"{ {k: v['max_inflight'] for k, v in st['gates'].items()} }")
            check("T13f 重叠窗口确实观测到主镜像回读闸门被占用",
                  saw_busy["primary"],
                  f"samples={len(gate_samples)} saw_busy={saw_busy}")

            # T14 探测回读在途（且闸门被占）时，正式查询照常秒回走主路。
            long_probe = asyncio.create_task(c.post("/probe", json={
                "observation_timeout": 3.0,
                "primary_sync_delay": 5.0,
                "backup_sync_delay": 5.0,
            }, timeout=20))
            await asyncio.sleep(0.7)
            t0 = time.time()
            rn = await c.get("/devices/dev-during-probe")
            el_n = time.time() - t0
            r_long = await long_probe
            jl = r_long.json()
            check("T14a 探测在途时正式查询 200、走主路且快速",
                  rn.status_code == 200
                  and rn.headers.get("x-upstream") == "primary"
                  and el_n < 1.5,
                  f"code={rn.status_code} upstream={rn.headers.get('x-upstream')} "
                  f"elapsed={el_n:.2f}s")
            check("T14b 慢同步长探测两路均超时",
                  jl["paths"]["primary"]["verdict"] == "timeout"
                  and jl["paths"]["backup"]["verdict"] == "timeout",
                  str({k: v["verdict"] for k, v in jl["paths"].items()}))
            last_probe_seq = jl["seq"]

            # T15 镜像侧迟到旧心跳保护（直连镜像，专用设备，不污染 dev-probe）。
            stale_dev = "dev-stale-selftest"
            await c.post(f"{hp}/heartbeats/{stale_dev}",
                         params={"seq": 9001, "primary_sync_delay": 1.0}, timeout=5)
            await c.post(f"{hp}/heartbeats/{stale_dev}",
                         params={"seq": 9002, "primary_sync_delay": 0.1}, timeout=5)
            await asyncio.sleep(1.6)
            rs = await c.get(f"{hp}/devices/{stale_dev}")
            hbs = (await c.get(f"{hp}/_internal/heartbeats")).json()
            check("T15a 延迟乱序：较新 9002 保留、迟到旧 9001 被丢弃",
                  rs.json().get("heartbeat_seq") == 9002
                  and hbs["devices"][stale_dev]["seq"] == 9002
                  and hbs["stale_dropped"] >= 1,
                  f"device_seq={rs.json().get('heartbeat_seq')} "
                  f"stale_dropped={hbs['stale_dropped']}")
            # 新值已提交后，迟到的旧/重复序号（零延迟）同样不得覆盖。
            await c.post(f"{hp}/heartbeats/{stale_dev}",
                         params={"seq": 9003, "primary_sync_delay": 0.0}, timeout=5)
            await asyncio.sleep(0.3)
            await c.post(f"{hp}/heartbeats/{stale_dev}",
                         params={"seq": 9002, "primary_sync_delay": 0.0}, timeout=5)
            await asyncio.sleep(0.3)
            rs2 = await c.get(f"{hp}/devices/{stale_dev}")
            hbs2 = (await c.get(f"{hp}/_internal/heartbeats")).json()
            check("T15b 迟到旧序号/重复序号不覆盖已提交的较新值 9003",
                  rs2.json().get("heartbeat_seq") == 9003
                  and hbs2["devices"][stale_dev]["seq"] == 9003
                  and hbs2["stale_dropped"] > hbs["stale_dropped"],
                  f"device_seq={rs2.json().get('heartbeat_seq')} "
                  f"stale_dropped={hbs2['stale_dropped']}")
            # 备镜像同样验证角色前缀参数与序号保护。
            stale_dev_b = "dev-stale-selftest-b"
            await c.post(f"{hb}/heartbeats/{stale_dev_b}",
                         params={"seq": 7001, "backup_sync_delay": 0.8}, timeout=5)
            await c.post(f"{hb}/heartbeats/{stale_dev_b}",
                         params={"seq": 7002, "backup_sync_delay": 0.1}, timeout=5)
            await asyncio.sleep(1.2)
            rsb = await c.get(f"{hb}/devices/{stale_dev_b}")
            check("T15c 备镜像旧心跳保护生效且 backup_ 角色参数被识别",
                  rsb.json().get("heartbeat_seq") == 7002,
                  f"backup device_seq={rsb.json().get('heartbeat_seq')}")

            # T16 探测状态与留痕（此时共 5 轮：T11/T12/T13A/T13B/T14）。
            pst = (await c.get("/probe/status")).json()
            hist = (await c.get("/_internal/probes")).json()
            hist_seqs = {r["seq"] for r in hist["rounds"]}
            check("T16a /probe/status 序号/轮次/闸门统计一致",
                  pst["seq"] == last_probe_seq == 5
                  and pst["total_rounds"] == 5
                  and all(g["limit"] == 1 for g in pst["gates"].values()),
                  f"status_seq={pst['seq']} total={pst['total_rounds']} "
                  f"last_probe_seq={last_probe_seq}")
            check("T16b /_internal/probes 保留重叠轮且每路判定齐全",
                  {seq_a, seq_b} <= hist_seqs
                  and len(hist["rounds"]) == 5
                  and all(set(r["paths"]) == {"primary", "backup"}
                          and r["summary"] for r in hist["rounds"]),
                  f"hist_seqs={sorted(hist_seqs)} n={len(hist['rounds'])}")

            # T17 入参校验：非法值 400 且不创建轮次。
            r_bad_obs = await c.post("/probe", json={"observation_timeout": -1}, timeout=5)
            r_bad_min = await c.post("/probe", json={"observation_timeout": 0.001}, timeout=5)
            r_bad_dev = await c.post("/probe", json={"device_id": "../etc"}, timeout=5)
            r_bad_q = await c.post("/probe?observation_timeout=abc", timeout=5)
            r_bad_delay = await c.post("/probe", json={"backup_sync_delay": 999}, timeout=5)
            check("T17 非法时限/设备号/查询参数/延迟均返回 400 且不建轮次",
                  r_bad_obs.status_code == 400
                  and r_bad_min.status_code == 400
                  and r_bad_dev.status_code == 400
                  and r_bad_q.status_code == 400
                  and r_bad_delay.status_code == 400
                  and (await c.get("/probe/status")).json()["total_rounds"] == 5,
                  f"codes={r_bad_obs.status_code},{r_bad_min.status_code},"
                  f"{r_bad_dev.status_code},{r_bad_q.status_code},"
                  f"{r_bad_delay.status_code}")

            # T18 纯 query 参数形式（curl 友好）发起探测也能跑通。
            rq = await c.post(
                "/probe?observation_timeout=3&primary_sync_delay=0.2&backup_sync_delay=0.2",
                timeout=10)
            jq = rq.json()
            check("T18 query 参数探测成功（seq=6）且两路 measured",
                  rq.status_code == 200 and jq.get("seq") == 6
                  and jq["paths"]["primary"]["verdict"] == "measured"
                  and jq["paths"]["backup"]["verdict"] == "measured",
                  f"code={rq.status_code} seq={jq.get('seq')} "
                  f"verdicts={ {k: v['verdict'] for k, v in jq.get('paths', {}).items()} }")

            # T19 同镜像回读闸门的排队边界：A 轮主路在 dev-probe 上慢同步，
            # 整个 2s 观察窗占着主镜像闸门；0.3s 后 B 轮用**另一台设备**
            # （不会让 A 读到更大序号而提前释放闸门）、1s 观察窗、主同步 0.1s
            # 本可秒成——但其主路回读在主闸门上排队到自己时限 -> timeout /
            # readback_slot_busy；B 的备路走独立闸门，不受影响、正常 measured。
            t_a2 = asyncio.create_task(c.post("/probe", json={
                "observation_timeout": 2.0,
                "primary_sync_delay": 10.0,
                "backup_sync_delay": 0.1,
            }, timeout=15))
            await asyncio.sleep(0.3)
            r_b2 = await c.post("/probe", json={
                "observation_timeout": 1.0,
                "device_id": "dev-queue-test",
                "primary_sync_delay": 0.1,
                "backup_sync_delay": 0.1,
            }, timeout=15)
            jb2 = r_b2.json()
            pb_b2, bb_b2 = jb2["paths"]["primary"], jb2["paths"]["backup"]
            check("T19a 同镜像闸门被前轮占用 -> B 主路排队到时限判 slot_busy 超时",
                  r_b2.status_code == 200
                  and pb_b2["verdict"] == "timeout"
                  and pb_b2["reason"] == "readback_slot_busy",
                  f"B-primary={pb_b2['verdict']} reason={pb_b2['reason']} "
                  f"elapsed={pb_b2['elapsed_ms']}ms")
            check("T19b 主/备闸门独立：B 备路不被主闸门排队影响，正常 measured",
                  bb_b2["verdict"] == "measured"
                  and bb_b2["observed_seq"] == jb2["seq"],
                  f"B-backup={bb_b2['verdict']} {bb_b2['elapsed_ms']}ms seq={jb2.get('seq')}")
            r_a2 = await t_a2
            ja2 = r_a2.json()
            check("T19c 占闸的 A 轮主路自身观察到期超时、备路独立测得",
                  r_a2.status_code == 200
                  and ja2["paths"]["primary"]["verdict"] == "timeout"
                  and ja2["paths"]["backup"]["verdict"] == "measured",
                  str({k: v["verdict"] for k, v in ja2["paths"].items()}))

    except Exception as exc:  # noqa: BLE001
        check("harness", False, f"异常: {type(exc).__name__}: {exc}")
        h.dump_logs()
    finally:
        h.stop()

    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n共 {len(RESULTS)} 项，失败 {len(failed)} 项")
    if failed:
        print("失败项:", failed)
        return 1
    print("全部通过 ✔")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
