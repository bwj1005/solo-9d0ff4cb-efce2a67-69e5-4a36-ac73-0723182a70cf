#!/usr/bin/env bash
# 命令行复现规定剧本的 curl 示例。
# 用法：scripts/demo_curl.sh [BASE_URL]
set -euo pipefail
BASE="${1:-${BASE_URL:-http://127.0.0.1:8080}}"

echo "== 健康检查 =="
curl -s "$BASE/api/health" | python3 -m json.tool

echo
echo "== 一键标准剧本（普通信号）：[11,12] -> [21,22] =="
curl -s -X POST "$BASE/api/scenarios/standard" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"normal","exit_before_drain":false}' \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); r=d["round"];
print("status:", r["status"]); print("receipts:", r["received_order"]);
print("verdicts:", {x["id"]:x["verdict"] for x in r["reconciliation"]});
[print("check", c["passed"], c["name"], "=>", c["actual"]) for c in d["checks"]]'

echo
echo "== 一键标准剧本（实时信号） =="
curl -s -X POST "$BASE/api/scenarios/standard" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"realtime","exit_before_drain":false}' \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); r=d["round"];
print("status:", r["status"]); print("receipts:", r["received_order"]);
print("verdicts:", {x["id"]:x["verdict"] for x in r["reconciliation"]})'

echo
echo "== 排空前退出注入（普通信号）：未收编号应保留待核 =="
curl -s -X POST "$BASE/api/scenarios/standard" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"normal","exit_before_drain":true}' \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); r=d["round"];
print("status:", r["status"]); print("receipts:", r["received_order"]);
print("verdicts:", {x["id"]:x["verdict"] for x in r["reconciliation"]})'

echo
echo "== 轮次列表（预览前 60 行） =="
# head 提前关闭管道会让 json.tool 收到 BrokenPipe；pipefail 下需显式容忍，
# 否则脚本会在后续超时演示段之前中止。
curl -s "$BASE/api/rounds" | python3 -m json.tool | head -60 || true

echo
echo "== 超时结论锁定：drain_idle_ms=1500，resume 只等 0.2s，发 [11,12] =="
RID=$(curl -s -X POST "$BASE/api/rounds" -H 'Content-Type: application/json' \
  -d '{"mode":"normal","drain_idle_ms":1500}' \
  | python3 -c 'import json,sys;print(json.load(sys.stdin)["round_id"])')
echo "round: $RID"
curl -s -X POST "$BASE/api/rounds/$RID/batches" -H 'Content-Type: application/json' \
  -d '{"ids":[11,12]}' >/dev/null
echo "-- 超时响应（本轮结论：drain_timeout，[11] 已实收，12 待核，结论锁定）--"
curl -s -X POST "$BASE/api/rounds/$RID/resume" -H 'Content-Type: application/json' \
  -d '{"wait_timeout":0.2}' \
  | python3 -c 'import json,sys; r=json.load(sys.stdin);
print("status:", r["status"], "| sealed:", r.get("sealed"));
print("received_order:", r["received_order"]);
print("verdicts:", {x["id"]:x["verdict"] for x in r["reconciliation"]})'
echo "-- 等待 2.4s 让晚到 drained/退出到达后，再查原轮（结论必须不变）--"
sleep 2.4
curl -s "$BASE/api/rounds/$RID" \
  | python3 -c 'import json,sys; r=json.load(sys.stdin);
print("status:", r["status"], "| sealed:", r.get("sealed"));
print("received_order:", r["received_order"]);
print("verdicts:", {x["id"]:x["verdict"] for x in r["reconciliation"]});
print("events:", [e.get("event") for e in r["events"]])'
echo "-- 落盘报告：data/rounds/$RID/report.json 应与超时响应同结论 --"
if [ -f "data/rounds/$RID/report.json" ]; then
  python3 -c 'import json; r=json.load(open("data/rounds/'"$RID"'/report.json"));
print("report status:", r["status"], "| verdicts:",
      {x["id"]:x["verdict"] for x in r["reconciliation"]})'
else
  echo "（本机仓库 data/ 下未找到报告；若服务运行在 Docker Compose，报告挂载于 ./data/rounds/$RID/report.json）"
fi
