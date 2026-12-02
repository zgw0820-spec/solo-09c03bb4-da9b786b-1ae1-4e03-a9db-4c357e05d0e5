"""设备状态镜像服务（模拟回源 + 心跳同步）。

两类能力：

1. 设备查询 ``GET /devices/{device_id}``：返回设备在线状态与最近心跳，
   支持通过查询参数模拟异常回包，供代理演示使用：
     delay=<秒>          整体延迟后才开始响应
     hang=<秒>           只回响应头，正文挂起指定秒数（测试"先到响应头不算成功"）
     truncate=1          正文发一半直接断开（测试截断）
     status=<码>         返回非 200（测试主路报错）

2. 心跳接入 ``POST /heartbeats/{device_id}?seq=<递增序号>``：
   代理探测轮次为预留测试设备发心跳；镜像把心跳放进"同步管道"，
   经过 ``sync_delay``（可由环境变量 HEARTBEAT_SYNC_DELAY 按主/备分别配置，
   也可由请求参数 sync_delay / {role}_sync_delay 单次覆盖）后才提交到
   设备查询视图。提交时按序号单调保护：迟到的旧心跳（seq 不大于已提交值）
   一律丢弃，查询接口始终保留较新的值。

故障参数支持通用名（delay）和按角色前缀（primary_delay / backup_delay 等），
带角色前缀的参数优先；一旦请求里出现角色前缀参数，就按角色严格隔离，
通用名不再回退，避免故障参数从主路漏到备路。
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

ROLE = os.getenv("MIRROR_ROLE", "mirror")
SERVICE_NAME = os.getenv("SERVICE_NAME", ROLE)

# 本镜像心跳同步管道的基础延迟（秒）：主、备镜像可在 compose 里分别设置，
# 从而模拟"主镜像同步快、备镜像同步慢"（或反过来）。请求参数可单次覆盖。
HEARTBEAT_SYNC_DELAY = float(os.getenv("HEARTBEAT_SYNC_DELAY", "0") or "0")

# 单次心跳同步延迟上限，防止演示时传入超大值把事件循环睡死
MAX_SYNC_DELAY = float(os.getenv("MIRROR_MAX_SYNC_DELAY", "60"))

app = FastAPI(title=f"device-status-mirror ({ROLE})")


def _param(request: Request, name: str) -> str | None:
    """取参数：角色前缀名（primary_/backup_）优先。

    一旦请求里带了任何角色前缀参数，就按角色严格隔离，不再回退通用名，
    避免 primary_* 故障参数漏到备路、备路被连带打挂。
    """
    q = request.query_params
    prefixed = q.get(f"{ROLE}_{name}")
    if prefixed is not None:
        return prefixed
    if any(k.startswith(("primary_", "backup_")) for k in q):
        return None
    return q.get(name)


def _float_param(request: Request, name: str, default: float = 0.0) -> float:
    raw = _param(request, name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _int_param(request: Request, name: str, default: int = 0) -> int:
    raw = _param(request, name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


class HeartbeatStore:
    """每设备保存"已提交到查询视图"的最新心跳。

    心跳到达后并不立即可见，而是进入带延迟的同步任务；任务真正提交时
    再做一次序号比较——这样即使旧心跳的同步任务比新心跳晚结束
    （迟到的旧心跳），也不会覆盖较新的值。
    """

    def __init__(self) -> None:
        # device_id -> 已提交心跳 {seq, heartbeat_at, committed_at}
        self._values: dict[str, dict[str, Any]] = {}
        # device_id -> 仍在同步管道中的序号集合（观测用）
        self.pending: dict[str, set[int]] = {}
        self._tasks: set[asyncio.Task] = set()
        self.accepted = 0       # 收到的心跳条数
        self.committed = 0      # 实际写入查询视图的条数
        self.stale_dropped = 0  # 因序号旧于已提交值而丢弃的条数
        self._lock = asyncio.Lock()

    def get(self, device_id: str) -> dict[str, Any] | None:
        return self._values.get(device_id)

    def snapshot(self) -> dict[str, Any]:
        return {
            "role": ROLE,
            "accepted": self.accepted,
            "committed": self.committed,
            "stale_dropped": self.stale_dropped,
            "pending_tasks": sum(len(v) for v in self.pending.values()),
            "pending": {dev: sorted(seqs) for dev, seqs in self.pending.items() if seqs},
            "devices": {
                dev: {
                    "seq": v["seq"],
                    "heartbeat_at": v.get("heartbeat_at"),
                    "committed_at": v["committed_at"],
                }
                for dev, v in self._values.items()
            },
        }

    async def receive(
        self,
        device_id: str,
        seq: int,
        heartbeat_at: str | None,
        delay: float,
    ) -> dict[str, Any]:
        """接收一条心跳并安排延迟同步；立即返回接收确认。"""
        self.accepted += 1
        self.pending.setdefault(device_id, set()).add(seq)
        task = asyncio.create_task(
            self._commit_later(device_id, seq, heartbeat_at, delay),
            name=f"hb-sync-{device_id}-{seq}",
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        current = self._values.get(device_id)
        return {
            "ok": True,
            "mirror": ROLE,
            "service": SERVICE_NAME,
            "device_id": device_id,
            "seq": seq,
            "sync_delay_s": round(delay, 3),
            "accepted_at": time.time(),
            "current_seq": current["seq"] if current else 0,
            "pending_seq": seq,
        }

    async def _commit_later(
        self,
        device_id: str,
        seq: int,
        heartbeat_at: str | None,
        delay: float,
    ) -> None:
        try:
            if delay > 0:
                await asyncio.sleep(delay)
            # 提交点再次校验序号：同步延迟期间可能已有更新的心跳提交，
            # 此时本条（可能是迟到的旧心跳）必须丢弃，保留较新值。
            async with self._lock:
                current = self._values.get(device_id)
                if current is not None and seq <= current["seq"]:
                    self.stale_dropped += 1
                    return
                self._values[device_id] = {
                    "seq": seq,
                    "heartbeat_at": heartbeat_at
                    or datetime.now(timezone.utc).isoformat(),
                    "committed_at": time.time(),
                }
                self.committed += 1
        finally:
            seqs = self.pending.get(device_id)
            if seqs is not None:
                seqs.discard(seq)
                if not seqs:
                    self.pending.pop(device_id, None)


heartbeats = HeartbeatStore()


@app.get("/health")
async def health() -> dict:
    return {
        "ok": True,
        "role": ROLE,
        "service": SERVICE_NAME,
        "heartbeat_sync_delay_s": HEARTBEAT_SYNC_DELAY,
        "heartbeats": heartbeats.snapshot(),
    }


@app.get("/_internal/heartbeats")
async def get_heartbeats() -> dict:
    """镜像侧心跳存储与同步管道观测（自测/演示用）。"""
    return heartbeats.snapshot()


@app.post("/heartbeats/{device_id}")
async def receive_heartbeat(device_id: str, request: Request) -> JSONResponse:
    """接收测试心跳：seq 为轮次递增序号，sync_delay 控制本镜像同步慢度。"""
    raw_seq = request.query_params.get("seq")
    if raw_seq is None:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "missing required query param: seq",
                     "mirror": ROLE},
        )
    try:
        seq = int(raw_seq)
    except (TypeError, ValueError):
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": f"invalid seq: {raw_seq!r}",
                     "mirror": ROLE},
        )
    if seq < 0:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "seq must be >= 0", "mirror": ROLE},
        )

    # 请求参数单次覆盖环境基线；角色前缀参数经 _param 严格隔离。
    delay = _float_param(request, "sync_delay", default=HEARTBEAT_SYNC_DELAY)
    if delay < 0:
        delay = 0.0
    if delay > MAX_SYNC_DELAY:
        delay = MAX_SYNC_DELAY

    heartbeat_at = request.query_params.get("heartbeat_at")
    ack = await heartbeats.receive(device_id, seq, heartbeat_at, delay)
    return JSONResponse(status_code=202, content=ack)


@app.get("/devices/{device_id}")
async def get_device(device_id: str, request: Request):
    delay = _float_param(request, "delay")
    hang = _float_param(request, "hang")
    truncate = _int_param(request, "truncate")
    status = _int_param(request, "status", default=200)

    if delay > 0:
        await asyncio.sleep(delay)

    if status != 200:
        return JSONResponse(
            status_code=status,
            content={
                "error": f"simulated upstream error {status}",
                "device_id": device_id,
                "mirror": ROLE,
            },
        )

    hb = heartbeats.get(device_id)
    body = {
        "device_id": device_id,
        "online": True,
        # 有已提交心跳就回放心跳时间与序号；否则保持原静态演示值（seq=0）。
        "last_heartbeat": hb["heartbeat_at"] if hb else "2026-12-01T08:30:00Z",
        "heartbeat_seq": hb["seq"] if hb else 0,
        "mirror": ROLE,
        "served_by": SERVICE_NAME,
    }
    payload = json.dumps(body, ensure_ascii=False)

    if hang > 0:
        # 先回响应头，正文长时间不到 —— 代理不能据此判定成功。
        async def hanging_stream():
            yield b""
            await asyncio.sleep(hang)
            yield payload.encode("utf-8")

        return StreamingResponse(hanging_stream(), media_type="application/json")

    if truncate:
        # 只发半截 JSON 后直接断开连接。
        # 不设置 Content-Length：让对端通过"连接提前关闭"识别正文截断，
        # （httpx 会抛 RemoteProtocolError，代理据此判定该路失败）。
        half = payload[: max(1, len(payload) // 2)].encode("utf-8")

        async def truncated_stream():
            yield half

        return StreamingResponse(
            truncated_stream(),
            media_type="application/json",
        )

    return JSONResponse(
        content=body,
        headers={"X-Mirror": ROLE, "X-Served-At": f"{time.time():.3f}"},
    )
