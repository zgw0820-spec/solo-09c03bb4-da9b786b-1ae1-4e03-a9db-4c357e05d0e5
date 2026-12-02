"""代理配置：全部可通过环境变量覆盖。"""
from __future__ import annotations

import os


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, default))


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, default))


# 两路共用、从接单起算的总时限（秒）
TOTAL_TIMEOUT = _float("PROXY_TOTAL_TIMEOUT", 3.0)

# 主路等待时间：超过它主路还没收完，有名额就补发备路（秒）
PRIMARY_WAIT = _float("PROXY_PRIMARY_WAIT", 1.0)

# 备路全局在途上限
BACKUP_MAX_INFLIGHT = _int("PROXY_BACKUP_MAX_INFLIGHT", 2)

# 单次回源 HTTP 超时（秒），给得比总时限略宽，真正的时限由 deadline 控制
UPSTREAM_HTTP_TIMEOUT = _float("PROXY_UPSTREAM_HTTP_TIMEOUT", 10.0)

# ---- 心跳传播探测（POST /probe）----

# 预留测试设备：探测轮次只为该设备发带递增序号的心跳
PROBE_DEVICE_ID = os.getenv("PROBE_DEVICE_ID", "dev-probe")

# 探测 API 未显式给观察时限时的默认值（秒）
PROBE_OBSERVATION_TIMEOUT = _float("PROBE_OBSERVATION_TIMEOUT", 5.0)

# 观察时限允许的上下限（秒），防止误传超大值长时间占用
PROBE_MIN_OBSERVATION_TIMEOUT = _float("PROBE_MIN_OBSERVATION_TIMEOUT", 0.05)
PROBE_MAX_OBSERVATION_TIMEOUT = _float("PROBE_MAX_OBSERVATION_TIMEOUT", 30.0)

# 回读轮询间隔（秒）
PROBE_POLL_INTERVAL = _float("PROBE_POLL_INTERVAL", 0.1)

# 单次回读 HTTP 请求超时（秒）；实际还会受该路剩余时限约束
PROBE_READ_HTTP_TIMEOUT = _float("PROBE_READ_HTTP_TIMEOUT", 2.0)

# 心跳 POST 到镜像的 HTTP 超时（秒）
PROBE_HEARTBEAT_HTTP_TIMEOUT = _float("PROBE_HEARTBEAT_HTTP_TIMEOUT", 5.0)

# 序号起始值（进程内单调递增；每次代理重启从该值开始）
PROBE_SEQ_START = _int("PROBE_SEQ_START", 1)

# 最近探测轮次在内存中的保留条数
PROBE_ROUNDS_MAX = _int("PROBE_ROUNDS_MAX", 50)

PRIMARY_URL = os.getenv("PRIMARY_URL", "http://primary:8000")
BACKUP_URL = os.getenv("BACKUP_URL", "http://backup:8000")

# 本地无 Docker 直跑时的默认值
if os.getenv("PRIMARY_URL") is None and os.path.exists("/.dockerenv") is False:
    PRIMARY_URL = "http://127.0.0.1:8001"
    BACKUP_URL = "http://127.0.0.1:8002"
