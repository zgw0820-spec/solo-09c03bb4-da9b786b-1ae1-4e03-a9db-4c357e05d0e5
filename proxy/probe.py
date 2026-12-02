"""心跳传播探测（POST /probe 的核心逻辑）。

语义（与检修运维的需求逐条对应）：

- 每轮为"预留测试设备"分配一个进程内单调递增的 ``seq``，先把同一条心跳
  （同序号）分别 POST 到主、备镜像的 ``/heartbeats/{device_id}``；
- 两路各自独立计时：基准是**本路心跳发出前**的单调时钟，互不等待；
- 心跳发出后在观察时限 ``observation_timeout`` 内轮询该镜像的
  ``GET /devices/{device_id}``：
    * 首次读到 ``heartbeat_seq == 本轮 seq`` 的有效 200 JSON
      -> verdict=measured，记录从发心跳到收齐的耗时；
    * 首次读到 ``heartbeat_seq > 本轮 seq`` -> verdict=overwritten（被覆盖），
      记录当时看到的更大序号与耗时；
    * 读到更小序号 / 回包无效 -> 继续轮询；
    * 时限到期仍未判定 -> verdict=timeout；
    * 心跳本身发不出去 -> verdict=error（与超时区分，便于排障）；
- 跨轮次重叠时，**每台镜像同时最多一笔探测回读**：用每镜像一个
  容量 1 的 ``ReadbackGate`` 串行化同镜像的回读轮询；主、备两个闸门
  互相独立，因此两路互不等待；闸门只管探测回读，正式 ``GET /devices``
  完全不经过它；
- 在闸门上排队等待的时间计入该路自己的观察时限（计时从心跳发出起），
  排队到时限仍拿不到闸门则该路判超时（reason=readback_slot_busy）。
"""
from __future__ import annotations

import asyncio
import json
from collections import deque
from datetime import datetime, timezone
from typing import Any

import httpx

from . import config

VERDICT_MEASURED = "measured"
VERDICT_OVERWRITTEN = "overwritten"
VERDICT_TIMEOUT = "timeout"
VERDICT_ERROR = "error"

# 各判定类别在汇总里的展示顺序
VERDICT_ORDER = (
    VERDICT_MEASURED,
    VERDICT_OVERWRITTEN,
    VERDICT_TIMEOUT,
    VERDICT_ERROR,
)


class ReadbackGate:
    """单台镜像的探测回读闸门：同一镜像同时最多一笔探测回读。"""

    def __init__(self, name: str) -> None:
        self.name = name
        self._sem = asyncio.Semaphore(1)
        self._lock = asyncio.Lock()
        self.inflight = 0       # 已拿到闸门、回读进行中
        self.waiting = 0       # 正在排队等闸门的轮次路径
        self.max_inflight = 0  # 高水位（结构上恒 <= 1）
        self.sessions = 0      # 累计获得闸门的回读笔数
        self.queue_timeouts = 0  # 排队期间耗尽观察时限的次数

    async def acquire(self, timeout: float) -> bool:
        """在 timeout 秒内获取闸门；超时返回 False（不抛异常）。"""
        async with self._lock:
            self.waiting += 1
        try:
            await asyncio.wait_for(self._sem.acquire(), timeout=max(timeout, 0.0))
        except asyncio.TimeoutError:
            async with self._lock:
                self.waiting -= 1
                self.queue_timeouts += 1
            return False
        except BaseException:
            async with self._lock:
                self.waiting -= 1
            raise
        async with self._lock:
            self.waiting -= 1
            self.inflight += 1
            self.sessions += 1
            self.max_inflight = max(self.max_inflight, self.inflight)
        return True

    def release(self) -> None:
        self.inflight -= 1
        self._sem.release()

    def stats(self) -> dict[str, Any]:
        return {
            "mirror": self.name,
            "limit": 1,
            "inflight": self.inflight,
            "waiting": self.waiting,
            "max_inflight": self.max_inflight,
            "sessions": self.sessions,
            "queue_timeouts": self.queue_timeouts,
        }


class ProbeManager:
    """探测轮次管理：递增序号、双闸门、最近轮次留痕。"""

    def __init__(self) -> None:
        self._seq = config.PROBE_SEQ_START - 1
        self.gates: dict[str, ReadbackGate] = {
            "primary": ReadbackGate("primary"),
            "backup": ReadbackGate("backup"),
        }
        self.rounds: deque[dict[str, Any]] = deque(
            maxlen=config.PROBE_ROUNDS_MAX)
        self.active_rounds = 0
        self.total_rounds = 0
        self.verdict_counts: dict[str, int] = {}

    def next_seq(self) -> int:
        # asyncio 单线程内自增无需锁；序号在进程内严格递增
        self._seq += 1
        return self._seq

    def status(self) -> dict[str, Any]:
        return {
            "seq": self._seq,
            "next_seq": self._seq + 1,
            "device_id": config.PROBE_DEVICE_ID,
            "poll_interval_s": config.PROBE_POLL_INTERVAL,
            "active_rounds": self.active_rounds,
            "total_rounds": self.total_rounds,
            "verdict_counts": dict(sorted(self.verdict_counts.items())),
            "gates": {name: gate.stats() for name, gate in self.gates.items()},
        }

    def history(self) -> list[dict[str, Any]]:
        # deque 新轮次在左（appendleft），直接转列表即最新在前
        return list(self.rounds)

    async def run_round(
        self,
        client: httpx.AsyncClient,
        *,
        observation_timeout: float,
        device_id: str,
        sync_delay: float | None = None,
        primary_sync_delay: float | None = None,
        backup_sync_delay: float | None = None,
    ) -> dict[str, Any]:
        seq = self.next_seq()
        round_id = f"probe-{seq:06d}"
        self.active_rounds += 1
        self.total_rounds += 1
        loop = asyncio.get_event_loop()
        round_started = loop.time()

        report: dict[str, Any] = {
            "round_id": round_id,
            "seq": seq,
            "device_id": device_id,
            "observation_timeout_s": observation_timeout,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "sync_delay_s": {
                "primary": primary_sync_delay
                if primary_sync_delay is not None else sync_delay,
                "backup": backup_sync_delay
                if backup_sync_delay is not None else sync_delay,
            },
            "paths": {},
            "elapsed_ms": None,
            "summary": {},
        }
        try:
            # 两路作为独立任务并发：各自发心跳、各自计时、各自过各自的闸门，
            # 一路超时/被覆盖都不影响另一路跑完并保留结果。
            roles = ("primary", "backup")
            path_tasks = [
                asyncio.create_task(
                    self._run_path(
                        client, "primary", config.PRIMARY_URL, seq,
                        device_id, observation_timeout,
                        primary_sync_delay
                        if primary_sync_delay is not None else sync_delay,
                    ),
                    name=f"{round_id}-primary-path",
                ),
                asyncio.create_task(
                    self._run_path(
                        client, "backup", config.BACKUP_URL, seq,
                        device_id, observation_timeout,
                        backup_sync_delay
                        if backup_sync_delay is not None else sync_delay,
                    ),
                    name=f"{round_id}-backup-path",
                ),
            ]
            # return_exceptions：单路任何未预期异常都收敛为该路 error 判定，
            # 不拖垮整轮、不影响另一路结果返回。
            outcomes = await asyncio.gather(*path_tasks, return_exceptions=True)
            for role, outcome in zip(roles, outcomes):
                if isinstance(outcome, BaseException):
                    path_report: dict[str, Any] = {
                        "mirror": role,
                        "base_url": getattr(config, f"{role.upper()}_URL", None),
                        "verdict": VERDICT_ERROR,
                        "elapsed_ms": None,
                        "observed_seq": None,
                        "last_observed_seq": None,
                        "attempts": 0,
                        "reason": (
                            f"internal path error: "
                            f"{type(outcome).__name__}: {outcome}"),
                        "last_read_error": None,
                        "heartbeat": None,
                        "last_heartbeat": None,
                        "served_by": None,
                    }
                else:
                    path_report = outcome
                report["paths"][role] = path_report
                key = f"{role}:{path_report['verdict']}"
                self.verdict_counts[key] = self.verdict_counts.get(key, 0) + 1

            report["elapsed_ms"] = round(
                (loop.time() - round_started) * 1000, 1)
            report["summary"] = self._summarize(report["paths"])
            # 留痕（含每路完整判定），供 /_internal/probes 与自测核对
            self.rounds.appendleft(report)
            return report
        finally:
            self.active_rounds -= 1

    @staticmethod
    def _summarize(paths: dict[str, dict[str, Any]]) -> dict[str, list[str]]:
        summary: dict[str, list[str]] = {v: [] for v in VERDICT_ORDER}
        for role, path in paths.items():
            summary.setdefault(path["verdict"], []).append(role)
        return summary

    async def _run_path(
        self,
        client: httpx.AsyncClient,
        role: str,
        base_url: str,
        seq: int,
        device_id: str,
        observation_timeout: float,
        delay_override: float | None,
    ) -> dict[str, Any]:
        gate = self.gates[role]
        loop = asyncio.get_event_loop()

        path: dict[str, Any] = {
            "mirror": role,
            "base_url": base_url,
            "verdict": VERDICT_TIMEOUT,  # 默认结局：到期未判定
            "elapsed_ms": None,
            "observed_seq": None,        # 判定时命中/更大的序号
            "last_observed_seq": None,   # 最后一次有效回包看到的序号
            "attempts": 0,
            "reason": None,
            "last_read_error": None,
            "heartbeat": None,
            "last_heartbeat": None,
            "served_by": None,
        }

        # 计时基准：本路心跳发出前一刻（两路各自独立）
        t_send = loop.time()

        # ---- 第一步：发带递增序号的心跳（发送不受回读闸门限制）----
        hb_params: dict[str, Any] = {"seq": seq}
        if delay_override is not None:
            # 角色前缀参数：只作用于对应角色的镜像，严格隔离
            hb_params[f"{role}_sync_delay"] = delay_override
        hb_url = f"{base_url.rstrip('/')}/heartbeats/{device_id}"
        try:
            resp = await client.post(
                hb_url,
                params=hb_params,
                timeout=config.PROBE_HEARTBEAT_HTTP_TIMEOUT,
            )
            if resp.status_code != 202:
                path["verdict"] = VERDICT_ERROR
                path["reason"] = (
                    f"heartbeat accepted failed: HTTP {resp.status_code}: "
                    f"{resp.text[:200]}"
                )
                path["elapsed_ms"] = round((loop.time() - t_send) * 1000, 1)
                return path
            ack = resp.json()
            path["heartbeat"] = {
                "http_status": resp.status_code,
                "ack_ms": round((loop.time() - t_send) * 1000, 1),
                "mirror_current_seq": ack.get("current_seq"),
                "sync_delay_s": ack.get("sync_delay_s"),
            }
        except (httpx.HTTPError, json.JSONDecodeError) as exc:
            path["verdict"] = VERDICT_ERROR
            path["reason"] = (
                f"heartbeat send failed: {type(exc).__name__}: {exc}"
            )
            path["elapsed_ms"] = round((loop.time() - t_send) * 1000, 1)
            return path

        # 该路自己的观察时限：从心跳发出起算
        deadline = t_send + observation_timeout

        # ---- 第二步：取得本镜像的回读闸门（每镜像至多一笔在途）----
        if not await gate.acquire(timeout=deadline - loop.time()):
            path["verdict"] = VERDICT_TIMEOUT
            path["reason"] = "readback_slot_busy"
            path["elapsed_ms"] = round((loop.time() - t_send) * 1000, 1)
            return path

        # ---- 第三步：时限内轮询设备查询接口，按序号判定 ----
        try:
            device_url = f"{base_url.rstrip('/')}/devices/{device_id}"
            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    path["verdict"] = VERDICT_TIMEOUT
                    path["reason"] = "observation_deadline"
                    path["elapsed_ms"] = round((loop.time() - t_send) * 1000, 1)
                    return path

                path["attempts"] += 1
                try:
                    r = await client.get(
                        device_url,
                        timeout=min(max(remaining, 0.01),
                                    config.PROBE_READ_HTTP_TIMEOUT),
                    )
                    if r.status_code != 200:
                        path["last_read_error"] = f"non-200 status: {r.status_code}"
                    else:
                        data = r.json()
                        seen = data.get("heartbeat_seq") if isinstance(data, dict) else None
                        if isinstance(seen, int) and not isinstance(seen, bool):
                            path["last_observed_seq"] = seen
                            if seen == seq:
                                # 时限内首次收齐本轮序号的有效回包 -> 记耗时
                                path["verdict"] = VERDICT_MEASURED
                                path["observed_seq"] = seq
                                path["elapsed_ms"] = round(
                                    (loop.time() - t_send) * 1000, 1)
                                path["last_heartbeat"] = data.get("last_heartbeat")
                                path["served_by"] = data.get("served_by")
                                return path
                            if seen > seq:
                                # 先读到更大序号 -> 本轮被更新的轮次覆盖
                                path["verdict"] = VERDICT_OVERWRITTEN
                                path["observed_seq"] = seen
                                path["elapsed_ms"] = round(
                                    (loop.time() - t_send) * 1000, 1)
                                path["reason"] = (
                                    f"larger seq {seen} observed before "
                                    f"round seq {seq}"
                                )
                                return path
                            # seen < seq：心跳同步尚未追上，继续回读
                        else:
                            path["last_read_error"] = (
                                f"missing/invalid heartbeat_seq: {seen!r}")
                except (httpx.HTTPError, json.JSONDecodeError) as exc:
                    # 单次回读失败（超时/断连/坏 JSON）不算判定，继续轮询
                    path["last_read_error"] = f"{type(exc).__name__}: {exc}"

                wait = min(config.PROBE_POLL_INTERVAL, deadline - loop.time())
                if wait > 0:
                    await asyncio.sleep(wait)
        finally:
            gate.release()
