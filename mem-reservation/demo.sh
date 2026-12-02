#!/usr/bin/env bash
# End-to-end demo against a running mem-reservation service.
# Usage:
#   docker compose up -d --build
#   ./demo.sh
# Override the target with BASE_URL=http://host:port ./demo.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"

say() { printf '\n=== %s ===\n' "$1"; }
# Call an endpoint and print pretty JSON; non-2xx is expected for some steps,
# so the script keeps running and shows the error detail instead.
call() {
  local method="$1"; local path="$2"; local body="${3:-}"
  if [[ -n "$body" ]]; then
    curl -sS -X "$method" "${BASE_URL}${path}" \
      -H 'Content-Type: application/json' -d "$body" \
      | jq .
  else
    curl -sS -X "$method" "${BASE_URL}${path}" | jq .
  fi
}

reserve_one() {
  local ns="$1"; local mib="$2"
  curl -sS -X POST "${BASE_URL}/reservations" \
    -H 'Content-Type: application/json' \
    -d "{\"namespace\":\"${ns}\",\"pods\":[{\"containers\":[{\"name\":\"c\",\"resources\":{\"requests\":{\"memory\":${mib}}}}]}]}" \
    | jq -r .reservation_id
}

reconcile() {
  local ns="$1"; local seq="$2"; local used="$3"; shift 3
  local ids_json='[]'
  if [[ $# -gt 0 ]]; then
    ids_json=$(printf '%s\n' "$@" | jq -R . | jq -s .)
  fi
  curl -sS -X POST "${BASE_URL}/namespaces/${ns}/reconcile" \
    -H 'Content-Type: application/json' \
    -d "{\"snapshotSeq\":${seq},\"clusterUsedMiB\":${used},\"countedReservationIds\":${ids_json}}" \
    | jq .
}

say "1. 健康检查与两个内置命名空间 (team-a: 1024MiB/默认128, team-b: 512MiB/默认64)"
call GET /health
call GET /namespaces

say "2. 正常预留一批 Pod（含缺省请求、Mi 字符串、init 容器取最大值规则）"
RESERVE_RESP=$(curl -sS -X POST "${BASE_URL}/reservations" \
  -H 'Content-Type: application/json' -d '{
    "namespace": "team-a",
    "pods": [
      {"containers": [{"name": "web"}, {"name": "sidecar"}]},
      {
        "containers": [
          {"name": "app", "resources": {"requests": {"memory": 200}}},
          {"name": "log", "resources": {"requests": {"memory": "100Mi"}}}
        ],
        "initContainers": [
          {"name": "init-db", "resources": {"requests": {"memory": 400}}}
        ]
      }
    ]
  }')
echo "$RESERVE_RESP" | jq .
RID=$(echo "$RESERVE_RESP" | jq -r .reservation_id)
echo "拿到单号: ${RID}"

say "3. 超额批次必须整批拒绝（team-b 配额 512，本批需要 1000，占用量应保持不变）"
call POST /reservations '{
  "namespace": "team-b",
  "pods": [
    {"containers": [{"name": "ok", "resources": {"requests": {"memory": 100}}}]},
    {"containers": [{"name": "too-big", "resources": {"requests": {"memory": 900}}}]}
  ]
}'
call GET /namespaces/team-b

say "4. 在线调整 team-a 默认值为 256MiB（默认值版本号 +1）"
call PUT /namespaces/team-a/default-memory '{"defaultMemoryMiB": 256}'

say "5. 新批次按新版默认值计费：一个没填请求的容器现在占 256MiB"
call POST /reservations '{
  "namespace": "team-a",
  "pods": [{"containers": [{"name": "no-request"}]}]
}'

say "6. 按单号撤回，归还原占用量"
call POST "/reservations/${RID}/release"

say "7. 重复撤回只退一次（released_mib=0, already_released=true）"
call POST "/reservations/${RID}/release"

say "8. 撤回后的单号仍可查询"
call GET "/reservations/${RID}"

say "9. 并发演示：同时向 team-b 提交两个 300MiB 批次，只有一个成功"
CONCURRENT_RID=""
CONCURRENT_DIR=$(mktemp -d)
for i in 1 2; do
  curl -sS -X POST "${BASE_URL}/reservations" \
    -H 'Content-Type: application/json' \
    -d '{"namespace":"team-b","pods":[{"containers":[{"name":"c","resources":{"requests":{"memory":300}}}]}]}' \
    > "${CONCURRENT_DIR}/batch_${i}.json" &
done
wait
for i in 1 2; do
  echo "batch_${i}: $(jq -c . "${CONCURRENT_DIR}/batch_${i}.json")"
  CANDIDATE=$(jq -r '.reservation_id // empty' "${CONCURRENT_DIR}/batch_${i}.json")
  if [[ -n "$CANDIDATE" ]]; then CONCURRENT_RID="$CANDIDATE"; fi
done
rm -rf "${CONCURRENT_DIR}"
call GET /namespaces/team-b

# ---------------------------------------------------------------------------
# Reconciliation: 从预留到对账
# ---------------------------------------------------------------------------
say "10. 对账准备：撤掉并发演示留下的单（未计入，立即归还 300），再新预留 200MiB"
call POST "/reservations/${CONCURRENT_RID}/release"
REC_RID=$(reserve_one team-b 200)
echo "对账用单号: ${REC_RID}"
call GET /namespaces/team-b

say "11. 发布后集群已用 200MiB 且整批包含该预留单：对账序号 10，不应重复扣"
reconcile team-b 10 200 "$REC_RID"
call GET /namespaces/team-b

say "12. 重复提交序号 10（即使数字不同）：409 duplicate，账目不变"
reconcile team-b 10 0
call GET /namespaces/team-b

say "13. 过旧快照（序号 2 < 已生效 10）：409 stale，账目不变"
reconcile team-b 2 999
call GET /namespaces/team-b

say "14. 撤回一张已计入的单：只结清单号，集群用量等新快照更新"
call POST "/reservations/${REC_RID}/release"
call GET /namespaces/team-b
call GET "/reservations/${REC_RID}"

say "15. 新快照序号 11 把用量降为 0：该预留单结清，余额恢复"
reconcile team-b 11 0
call GET /namespaces/team-b

say "16. 漏单重扣：预留 150 并计入序号 12，随后序号 13 不再列出该单 -> 重新扣回"
KEEP_RID=$(reserve_one team-b 150)
reconcile team-b 12 150 "$KEEP_RID"
reconcile team-b 13 0
call GET /namespaces/team-b

say "17. 对账发现超额：集群已用 500 + 未计入 150 > 512，保留原单且拒绝新预留"
reconcile team-b 14 500
call GET /namespaces/team-b
call POST /reservations '{"namespace":"team-b","pods":[{"containers":[{"name":"x","resources":{"requests":{"memory":1}}}]}]}'
call GET "/reservations/${KEEP_RID}"

say "18. 并发：已计入单的撤回、新快照替换、新预留同时发生，最终账目唯一且自洽"
# team-a 此时仍有一张 256MiB 的未计入预留（第 5 步）。
# 先预留 100 并计入序号 100（集群用量 356 = 256 + 100）。
RACE_RID=$(reserve_one team-a 100)
reconcile team-a 100 356 "$RACE_RID"
# 并发：撤回该已计入单 + 新快照（用量 256、不再列出该单）+ 新预留 50。
# 无论三者以何种顺序进入命名空间锁，最终都应满足：
#   cluster_used_mib=256, uncounted_mib=256+50, used_mib=562, remaining_mib=462
reconcile team-a 101 256 >/dev/null &
P1=$!
curl -sS -X POST "${BASE_URL}/reservations/${RACE_RID}/release" >/dev/null &
P2=$!
reserve_one team-a 50 >/dev/null &
P3=$!
wait "$P1" "$P2" "$P3"
call GET /namespaces/team-a
call GET "/reservations/${RACE_RID}"

echo
echo "演示完成。交互式文档: ${BASE_URL}/docs"
