"""厂区值班屏代理：按设备号查在线状态和最近心跳。

正式查询策略（两路共用从接单起算的时限）：
1. 收到 GET 先查主镜像；
2. 主路报错，或超过设定等待时间还没"收完完整可解析的 200 JSON"时，
   有名额就向备镜像补发一次；
3. 只有先收齐且能解析的 HTTP 200 JSON 才算成功——响应头先到、正文截断、
   非 200、JSON 解析失败都不算；
4. 到总时限仍无完整结果则返回 504 超时；
5. 备路有全局在途上限，名额在本地回源结束（成功/失败/取消）后才释放，
   即使客户端已通过主路拿到结果；名额用完时主路照常工作。

心跳传播探测（POST /probe）：为预留测试设备发递增序号心跳，并发回读
主/备两台镜像，分别度量"心跳发出 -> 镜像查询接口首次出现本序号"的耗时；
支持重叠轮次、同镜像回读每轮至多一笔的闸门、被更大序号覆盖、单侧超时。
详见 proxy/probe.py 与 README。
"""
from __future__ import annotations

import asyncio
import json
import re
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import Body, FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from . import config
from .limiter import BackupSlotLimiter
from .probe import ProbeManager

# 预留测试设备号白名单（探测 body/query 里的 device_id 只允许安全字符）
_DEVICE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 全局共享 client：客户端拿到主路结果返回后，在途的后台备路回源仍要继续，
    # 不能随单个请求结束而关闭连接。
    app.state.http_client = httpx.AsyncClient(
        timeout=config.UPSTREAM_HTTP_TIMEOUT,
    )
    try:
        yield
    finally:
        await app.state.http_client.aclose()


app = FastAPI(title="device-status-proxy", lifespan=lifespan)

# 进程级全局备路在途名额
backup_limiter = BackupSlotLimiter(config.BACKUP_MAX_INFLIGHT)

# 心跳传播探测管理器（递增序号 + 每镜像一笔回读闸门 + 轮次留痕）
probe_manager = ProbeManager()

# 演示/自测用：记录每次请求的调度轨迹
traces: list[dict[str, Any]] = []
TRACES_MAX = 50


class ProbeRequestBody(BaseModel):
    """POST /probe 的 JSON 请求体；所有字段均可由同名 query 参数覆盖。"""

    observation_timeout: float | None = None
    device_id: str | None = None
    sync_delay: float | None = None
    primary_sync_delay: float | None = None
    backup_sync_delay: float | None = None


class UpstreamFailure(Exception):
    """回源未得到完整可解析的 200 JSON。"""


async def fetch_mirror(
    client: httpx.AsyncClient,
    base_url: str,
    device_id: str,
    query_string: str,
    deadline: float,
) -> dict[str, Any]:
    """完整取回一路回源结果。

    成功条件全部满足才返回 JSON：连接建立、收到完整正文（httpx 内部读流，
    连接提前断开会抛异常）、状态码 200、正文可解析为 JSON。
    响应头先到但正文挂起、正文截断都会在 await client.get 处抛异常。
    """
    loop = asyncio.get_event_loop()
    remaining = deadline - loop.time()
    if remaining <= 0:
        raise UpstreamFailure("deadline already reached")

    url = f"{base_url.rstrip('/')}/devices/{device_id}"
    if query_string:
        url = f"{url}?{query_string}"

    try:
        # timeout 取剩余时限：两路共用同一个 deadline
        resp = await client.get(
            url,
            timeout=min(remaining, config.UPSTREAM_HTTP_TIMEOUT),
        )
    except httpx.HTTPError as exc:
        # 连接错误、读超时、正文截断导致的读错误都在这里
        raise UpstreamFailure(f"{type(exc).__name__}: {exc}") from exc

    if resp.status_code != 200:
        raise UpstreamFailure(f"non-200 status: {resp.status_code}")

    try:
        data = resp.json()
    except json.JSONDecodeError as exc:
        raise UpstreamFailure(f"invalid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise UpstreamFailure("JSON body is not an object")
    return data


def _record(trace: dict[str, Any]) -> None:
    traces.append(trace)
    if len(traces) > TRACES_MAX:
        del traces[: len(traces) - TRACES_MAX]


@app.get("/health")
async def health() -> dict:
    return {
        "ok": True,
        "backup_limiter": backup_limiter.stats(),
        "probe": probe_manager.status(),
    }


@app.get("/_internal/traces")
async def get_traces() -> dict:
    return {"traces": traces, "limiter": backup_limiter.stats()}


@app.get("/probe/status")
async def probe_status() -> dict:
    """探测子系统实时状态：当前序号、活动轮次、两台镜像的回读闸门。"""
    return probe_manager.status()


@app.get("/_internal/probes")
async def get_probes() -> dict:
    """最近探测轮次的完整判定记录（最新在前）。"""
    return {"rounds": probe_manager.history(), "status": probe_manager.status()}


def _resolve_number(
    request: Request,
    key: str,
    body_value: float | None,
    default: float,
) -> tuple[float | None, str | None]:
    """query 参数优先于 JSON body，缺省用 default；返回 (值, 错误)。"""
    raw = request.query_params.get(key)
    if raw is not None:
        try:
            return float(raw), None
        except ValueError:
            return None, f"query 参数 {key} 必须是数字，收到 {raw!r}"
    if body_value is not None:
        return body_value, None
    return default, None


@app.post("/probe")
async def create_probe(
    request: Request,
    body: ProbeRequestBody | None = Body(default=None),
):
    """发起一轮心跳传播探测（可与上一轮重叠）。

    请求体或 query 可给：
      observation_timeout  观察时限（秒），从每路心跳发出起算，默认
                           PROBE_OBSERVATION_TIMEOUT；
      device_id            预留测试设备，默认 PROBE_DEVICE_ID=dev-probe；
      sync_delay           两路镜像心跳同步延迟的单次覆盖（秒）；
      primary_sync_delay / backup_sync_delay
                           分别只调慢主 / 备镜像的心跳同步（覆盖镜像环境基线）。

    响应 200，body.paths.primary / paths.backup 各自给出判定：
    measured（含 elapsed_ms）/ overwritten（被更大序号覆盖）/
    timeout（该路超时）/ error（心跳发送失败）；一路超时不影响另一路结果。
    """
    body = body or ProbeRequestBody()

    obs, err = _resolve_number(
        request, "observation_timeout", body.observation_timeout,
        config.PROBE_OBSERVATION_TIMEOUT)
    if err is not None:
        return JSONResponse(status_code=400, content={"error": err})
    assert obs is not None
    if obs < config.PROBE_MIN_OBSERVATION_TIMEOUT \
            or obs > config.PROBE_MAX_OBSERVATION_TIMEOUT:
        return JSONResponse(
            status_code=400,
            content={
                "error": (
                    f"observation_timeout 必须在 "
                    f"[{config.PROBE_MIN_OBSERVATION_TIMEOUT}, "
                    f"{config.PROBE_MAX_OBSERVATION_TIMEOUT}] 秒之间，"
                    f"收到 {obs}"),
            },
        )

    device_id = request.query_params.get("device_id") or body.device_id \
        or config.PROBE_DEVICE_ID
    if not _DEVICE_ID_RE.match(device_id):
        return JSONResponse(
            status_code=400,
            content={"error": (
                "device_id 只允许 1-64 位字母数字及 _.:-，且以字母数字开头"),
                "device_id": device_id},
        )

    delays: dict[str, float | None] = {}
    for key in ("sync_delay", "primary_sync_delay", "backup_sync_delay"):
        val, derr = _resolve_number(request, key, getattr(body, key), None)
        if derr is not None:
            return JSONResponse(status_code=400, content={"error": derr})
        if val is not None and (val < 0 or val > 60):
            return JSONResponse(
                status_code=400,
                content={"error": f"{key} 必须在 [0, 60] 秒之间，收到 {val}"},
            )
        delays[key] = val

    report = await probe_manager.run_round(
        request.app.state.http_client,
        observation_timeout=obs,
        device_id=device_id,
        sync_delay=delays["sync_delay"],
        primary_sync_delay=delays["primary_sync_delay"],
        backup_sync_delay=delays["backup_sync_delay"],
    )

    headers = {
        "X-Probe-Round": report["round_id"],
        "X-Probe-Seq": str(report["seq"]),
        "X-Proxy-Elapsed-Ms": str(report["elapsed_ms"]),
    }
    for role in ("primary", "backup"):
        headers[f"X-Probe-{role.title()}-Verdict"] = report["paths"][role]["verdict"]
    return JSONResponse(content=report, headers=headers)


@app.get("/devices/{device_id}")
async def proxy_device(device_id: str, request: Request):
    loop = asyncio.get_event_loop()
    started = loop.time()
    # 两路共用、从接单起算的时限
    deadline = started + config.TOTAL_TIMEOUT
    trace: dict[str, Any] = {
        "device_id": device_id,
        "started_at": started,
        "total_timeout": config.TOTAL_TIMEOUT,
        "primary_wait": config.PRIMARY_WAIT,
        "primary": None,
        "backup": None,
        "result": None,
        "elapsed_ms": None,
    }

    client = request.app.state.http_client

    primary_task = asyncio.create_task(
        fetch_mirror(
            client, config.PRIMARY_URL, device_id,
            request.url.query, deadline,
        ),
        name="primary-fetch",
    )

    def _primary_done(task: asyncio.Task) -> None:
        # 消费任务异常（竞速落败/超时取消的路径不会再 result()）
        entry = trace.get("primary") or {}
        if task.cancelled():
            entry.setdefault("final", "cancelled")
        elif (exc := task.exception()) is not None:
            entry.setdefault("final", f"failed: {exc}")
        trace["primary"] = entry

    primary_task.add_done_callback(_primary_done)

    backup_task: asyncio.Task | None = None
    backup_launched = False

    def _backup_done(task: asyncio.Task) -> None:
        # 消费后台任务异常，避免 "Task exception was never retrieved"；
        # 客户端若已走主路返回，这里只在轨迹里补记备路结局。
        entry = trace.get("backup") or {}
        if task.cancelled():
            entry["final"] = "cancelled"
        elif (exc := task.exception()) is not None:
            entry["final"] = f"failed: {exc}"
        else:
            entry["final"] = "completed"
        trace["backup"] = entry

    async def launch_backup(reason: str) -> None:
        """补发一次备路；名额获取本身也受总时限约束。

        名额耗尽时任务在信号量上排队（不影响主路），到总时限仍拿不到
        名额会被取消。
        """
        nonlocal backup_task, backup_launched
        if backup_launched:
            return
        backup_launched = True
        trace["backup"] = {
            "launched": True,
            "reason": reason,
            "launched_at_ms": round((loop.time() - started) * 1000, 1),
        }

        async def run_backup() -> dict[str, Any]:
            # 名额在整个本地回源期间占用，结束（含异常/取消）后才释放
            async with backup_limiter.acquire_slot():
                return await fetch_mirror(
                    client, config.BACKUP_URL, device_id,
                    request.url.query, deadline,
                )

        backup_task = asyncio.create_task(run_backup(), name="backup-fetch")
        backup_task.add_done_callback(_backup_done)

    # 阶段一：等主路收完，或等过主路等待窗口/总时限。
    # 一旦补发备路就跳出本阶段，交给阶段二的两路竞速统一处理，
    # 避免主路长期 pending 时备路完成事件无人接收。
    while not primary_task.done():
        now = loop.time()
        if now >= deadline:
            break
        if not backup_launched and now >= started + config.PRIMARY_WAIT:
            await launch_backup("primary_wait_exceeded")
            break
        timeout = (started + config.PRIMARY_WAIT - now) \
            if not backup_launched else (deadline - now)
        done, _ = await asyncio.wait(
            {primary_task}, timeout=max(timeout, 0.0),
            return_when=asyncio.FIRST_COMPLETED)
        if done:
            break  # 主路结束（成功或失败），下面统一判定

    # 阶段二/三：两路竞速——谁先收齐完整可解析的 200 JSON 就返回谁。
    # 主路报错时补发备路；备路失败不影响仍在途的主路。
    primary_judged = False

    def record_primary_failure(exc: UpstreamFailure) -> None:
        trace["primary"] = {"ok": False, "error": str(exc)}

    while True:
        # 主路若刚结束（成功/失败），先做一次判定
        if not primary_judged and primary_task.done() \
                and not primary_task.cancelled():
            primary_judged = True
            try:
                data = primary_task.result()
            except UpstreamFailure as exc:
                record_primary_failure(exc)
                if not backup_launched:
                    await launch_backup("primary_error")
            else:
                trace["primary"] = {
                    "ok": True,
                    "elapsed_ms": round((loop.time() - started) * 1000, 1),
                }
                trace["result"] = "primary"
                trace["elapsed_ms"] = trace["primary"]["elapsed_ms"]
                _record(trace)
                # 不取消已在途的备路：名额必须等本地回源结束才释放，
                # 它会自然跑完或在总时限处被兜底（后台任务）。
                return JSONResponse(
                    content=data,
                    headers={
                        "X-Upstream": "primary",
                        "X-Proxy-Elapsed-Ms": str(trace["elapsed_ms"]),
                    },
                )

        # 收集仍在途的任务，受同一个总时限约束
        watch = {t for t in (primary_task, backup_task)
                 if t is not None and not t.done()}
        remaining = deadline - loop.time()
        if not watch or remaining <= 0:
            break
        # 竞速：任一路先完成即唤醒（默认 ALL_COMPLETED 会等齐两路，
        # 备路即使先收完也要陪主路等到总时限）
        done, _ = await asyncio.wait(
            watch, timeout=remaining,
            return_when=asyncio.FIRST_COMPLETED)
        if not done:
            break  # 总时限到期

        for task in done:
            if task is backup_task:
                try:
                    data = task.result()
                except UpstreamFailure as exc:
                    trace["backup"] = {
                        **(trace["backup"] or {}), "ok": False,
                        "error": str(exc),
                    }
                    # 备路失败：主路若还在途就继续等，下一轮处理
                    continue
                trace["backup"] = {
                    **(trace["backup"] or {}), "ok": True,
                }
                trace["result"] = "backup"
                trace["elapsed_ms"] = round(
                    (loop.time() - started) * 1000, 1)
                _record(trace)
                return JSONResponse(
                    content=data,
                    headers={
                        "X-Upstream": "backup",
                        "X-Proxy-Elapsed-Ms": str(trace["elapsed_ms"]),
                    },
                )
            # primary_task 完成：交回循环顶部判定（可能成功或失败补发）

    # 阶段四：到期仍无完整结果 → 取消在途任务后报超时
    for task in (primary_task, backup_task):
        if task is not None and not task.done():
            task.cancel()
    for task in (primary_task, backup_task):
        if task is not None and not task.done():
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=0.5)
            except BaseException:
                pass

    trace["result"] = "timeout"
    trace["elapsed_ms"] = round((loop.time() - started) * 1000, 1)
    _record(trace)
    return JSONResponse(
        status_code=504,
        content={
            "error": "timeout: no complete parseable HTTP 200 JSON "
                     "from either mirror before deadline",
            "device_id": device_id,
            "trace": {
                "primary": trace["primary"],
                "backup": trace["backup"],
            },
        },
    )
