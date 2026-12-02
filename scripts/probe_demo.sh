#!/usr/bin/env bash
# 心跳传播探测 API 演示：
#   0. 健康与探测闸门状态
#   1. 基础探测：主/备分别以不同同步延迟回读，各自给出耗时
#   2. 重叠探测 + 被覆盖：A 轮主镜像慢同步，0.5s 后发起 B 轮（新序号），
#      A 的主路会先读到 B 的更大序号 -> overwritten；同镜像回读闸门全程
#      inflight 不超过 1；两路（主/备）互不等待
#   3. 单侧超时：主镜像 0.2s 同步完成，备镜像同步 6s > 观察时限 2s
#      -> primary=measured 保留耗时，backup=timeout
#   4. 镜像侧旧心跳保护：迟到的旧序号心跳不得覆盖较新值（直连主镜像验证）
#   5. 探测状态与最近轮次留痕
#
# 用法：
#   bash scripts/probe_demo.sh
#   PROXY_BASE=http://localhost:8080 PRIMARY_DIRECT=http://localhost:8001 \
#   BACKUP_DIRECT=http://localhost:8002 bash scripts/probe_demo.sh
set -u

BASE="${PROXY_BASE:-http://127.0.0.1:8080}"
PRIMARY_DIRECT="${PRIMARY_DIRECT:-http://127.0.0.1:8001}"
BACKUP_DIRECT="${BACKUP_DIRECT:-http://127.0.0.1:8002}"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

section() { printf '\n========== %s ==========\n' "$1"; }

# 把 /probe 响应 JSON 压成每路一行判定摘要（参数为响应文件路径）
summarize_probe() {
  python3 - "$1" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    r = json.load(f)
print(f"  round={r['round_id']} seq={r['seq']} "
      f"observation={r['observation_timeout_s']}s 整轮墙钟={r['elapsed_ms']}ms")
for role in ("primary", "backup"):
    p = r["paths"][role]
    bits = [f"verdict={p['verdict']}"]
    if p.get("elapsed_ms") is not None:
        bits.append(f"elapsed={p['elapsed_ms']}ms")
    if p.get("observed_seq") is not None:
        bits.append(f"observed_seq={p['observed_seq']}")
    if p.get("last_observed_seq") is not None and p["last_observed_seq"] != p.get("observed_seq"):
        bits.append(f"last_seq={p['last_observed_seq']}")
    if p.get("attempts"):
        bits.append(f"polls={p['attempts']}")
    if p.get("reason"):
        bits.append(f"reason={p['reason']}")
    hb = p.get("heartbeat") or {}
    if hb.get("sync_delay_s") is not None:
        bits.append(f"mirror_sync_delay={hb['sync_delay_s']}s")
    print(f"    {role:8s} " + "  ".join(bits))
print("  summary:", json.dumps(r.get("summary", {}), ensure_ascii=False))
PY
}

section "0. 健康检查 + 探测子系统状态（含每镜像回读闸门）"
curl -sS -m 5 "$BASE/health" | python3 -m json.tool
echo "--- /probe/status（精简）---"
curl -sS -m 5 "$BASE/probe/status" | python3 -c "
import json, sys
s = json.load(sys.stdin)
print('seq=%s next=%s active_rounds=%s total=%s' % (s['seq'], s['next_seq'], s['active_rounds'], s['total_rounds']))
for name, g in s['gates'].items():
    print('  gate %-7s limit=%s inflight=%s waiting=%s max_inflight=%s sessions=%s queue_timeouts=%s' % (
        name, g['limit'], g['inflight'], g['waiting'], g['max_inflight'], g['sessions'], g['queue_timeouts']))
"

section "1. 基础探测：观察时限 4s，主镜像同步 0.3s、备镜像 0.9s（单次参数覆盖）"
echo '$ curl -X POST "'"$BASE"'/probe" -H "Content-Type: application/json" \'
echo '     -d {"observation_timeout":4,"primary_sync_delay":0.3,"backup_sync_delay":0.9}'
curl -sS -m 15 -X POST "$BASE/probe" -H 'Content-Type: application/json' \
  -d '{"observation_timeout":4,"primary_sync_delay":0.3,"backup_sync_delay":0.9}' \
  -o "$TMP/round1.json" -w 'http_code=%{http_code} total=%{time_total}s\n'
summarize_probe "$TMP/round1.json"

section "2. 重叠探测：A 轮未出结果时发起 B 轮"
echo "  A 轮（seq 由代理分配）主镜像同步延迟 3.0s；A 发出 0.5s 后发起 B 轮"
echo "  （新递增序号，两路同步都只要 0.3s）。预期 A 主路先读到 B 的更大序号 -> overwritten。"
echo '$ curl -X POST "'"$BASE"'/probe" -d {"observation_timeout":6,"primary_sync_delay":3.0,"backup_sync_delay":0.3}  (背景 A)'
curl -sS -m 20 -X POST "$BASE/probe" -H 'Content-Type: application/json' \
  -d '{"observation_timeout":6,"primary_sync_delay":3.0,"backup_sync_delay":0.3}' \
  -o "$TMP/roundA.json" &
PA=$!
sleep 0.5
echo '$ curl -X POST "'"$BASE"'/probe" -d {"observation_timeout":6,"primary_sync_delay":0.3,"backup_sync_delay":0.3}  (B)'
curl -sS -m 20 -X POST "$BASE/probe" -H 'Content-Type: application/json' \
  -d '{"observation_timeout":6,"primary_sync_delay":0.3,"backup_sync_delay":0.3}' \
  -o "$TMP/roundB.json" &
PB=$!

echo "--- 重叠窗口内轮询 /probe/status（每镜像 inflight 应恒为 0/1，max_inflight<=1）---"
for i in $(seq 1 12); do
  curl -sS -m 3 "$BASE/probe/status" | python3 -c "
import json, sys
s = json.load(sys.stdin)
g = s['gates']
p, b = g['primary'], g['backup']
print('  sample#$i active_rounds=%s seq=%s P(inflight=%s,waiting=%s,max=%s) B(inflight=%s,waiting=%s,max=%s)' % (
    s['active_rounds'], s['seq'],
    p['inflight'], p['waiting'], p['max_inflight'],
    b['inflight'], b['waiting'], b['max_inflight']))
" || true
  sleep 0.1
done
wait "$PA" || true
wait "$PB" || true
echo "--- A 轮结果（预期：primary=overwritten 且 observed_seq=B 的序号；backup=measured）---"
summarize_probe "$TMP/roundA.json"
echo "--- B 轮结果（预期：两路均 measured，序号为 A+1；同镜像闸门短暂排队后拿到）---"
summarize_probe "$TMP/roundB.json"

section "3. 单侧超时：观察时限 2s，主 0.2s 同步完成，备 6s 才同步"
echo '$ curl -X POST "'"$BASE"'/probe?observation_timeout=2" -H "Content-Type: application/json" \'
echo '     -d {"primary_sync_delay":0.2,"backup_sync_delay":6}'
curl -sS -m 10 -X POST "$BASE/probe?observation_timeout=2" \
  -H 'Content-Type: application/json' \
  -d '{"primary_sync_delay":0.2,"backup_sync_delay":6}' \
  -o "$TMP/roundTO.json" -w 'http_code=%{http_code} total=%{time_total}s\n'
summarize_probe "$TMP/roundTO.json"
echo "  => 主路测得约 0.2~0.5s；备路 2s 到期判 timeout，主路结果原样保留。"

section "4. 镜像侧保护：迟到的旧心跳不得覆盖较新值（直连主镜像，专用设备 dev-stale-demo）"
DEV="dev-stale-demo"
echo "  4.1 发旧序号 9101，同步延迟 1.2s（迟到的旧心跳）"
curl -sS -m 5 -X POST "$PRIMARY_DIRECT/heartbeats/$DEV?seq=9101&primary_sync_delay=1.2"
echo
echo "  4.2 立即发新序号 9102，同步延迟 0.2s（较新值先提交）"
curl -sS -m 5 -X POST "$PRIMARY_DIRECT/heartbeats/$DEV?seq=9102&primary_sync_delay=0.2"
echo
echo "  等待 1.6s 让 9101 的延迟同步任务到期（应在提交点被序号守卫丢弃）..."
sleep 1.6
echo "  4.3 设备查询接口当前值（heartbeat_seq 必须仍是 9102）："
curl -sS -m 5 "$PRIMARY_DIRECT/devices/$DEV" | python3 -m json.tool
echo "  4.4 镜像心跳存储统计（stale_dropped 应 >= 1）："
curl -sS -m 5 "$PRIMARY_DIRECT/_internal/heartbeats" | python3 -m json.tool

section "5. 探测留痕：GET /_internal/probes（最近轮次，最新在前）"
curl -sS -m 5 "$BASE/_internal/probes" | python3 -c "
import json, sys
d = json.load(sys.stdin)
st = d['status']
print('status: seq=%s active=%s total=%s verdict_counts=%s' % (
    st['seq'], st['active_rounds'], st['total_rounds'], json.dumps(st['verdict_counts'], ensure_ascii=False)))
for r in d['rounds'][:6]:
    verdicts = {role: p['verdict'] for role, p in r['paths'].items()}
    print('  %s seq=%s obs=%ss wall=%sms verdicts=%s' % (
        r['round_id'], r['seq'], r['observation_timeout_s'], r['elapsed_ms'], verdicts))
"

echo
echo "演示完成。Docker Compose 下：PROXY_BASE=http://localhost:8080"
echo "PRIMARY_DIRECT=http://localhost:8001 BACKUP_DIRECT=http://localhost:8002 bash scripts/probe_demo.sh"
echo "compose 中主/备镜像可用 HEARTBEAT_SYNC_DELAY 环境变量分别设置默认心跳同步慢度。"
