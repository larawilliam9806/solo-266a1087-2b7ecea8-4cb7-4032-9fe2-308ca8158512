# 内存预留演练 API（Memory Reservation Rehearsal）

在 Kubernetes 批量发布 Pod **之前**演练内存配额：发布员提交一批 Pod 清单，服务按
整数 MiB 计算整批占用，配额够就整批预留、不够就整批拒绝，避免发布到一半才发现
ResourceQuota 不足。

发布后，集群配额里可能已经算进了预留单上的 Pod。为此提供**对账入口**：发布员按
命名空间提交采样序号、集群已用配额和已整批计入用量的预留单号，服务据此校正余额，
既不重复扣预留，也不会漏扣。

## 计费规则

- 内存一律按**整数 MiB**填报：可写裸整数 `128`，也可写 Kubernetes 风格字符串
  `"128Mi"`；其他单位（如 `"8Gi"`）和负数直接校验失败（HTTP 422）。
- 容器没有填 `resources.requests.memory` 时，采用其所属命名空间的默认值。
- 每个 Pod 的用量：
  `max(应用容器请求之和, init 容器请求中的最大值)`；没有 init 容器时第二项按 0 处理。
- 一批 Pod 的占用量 = 各 Pod 用量之和。
- 默认值可在线调整（带版本号，每次调整 `default_version + 1`）。一次批量预留从
  计算到入账全程持有命名空间锁，**整批使用同一版默认值**，不会出现半批按旧值、
  半批按新值。
- 预留记录会保存当时使用的默认值与版本号，事后可查。
- 并发模型：每个命名空间一把独立异步锁。同命名空间的并发提交串行裁决，整批预留
  或整批拒绝；**不同命名空间互不阻塞**。
- 撤回按单号归还原占用量；重复撤回是幂等操作，只退一次（第二次返回
  `released_mib=0, already_released=true`）。

> 说明：当前把 `initContainers` 中的容器一律视为“普通 init 容器”参与取最大值，
> 未区分 K8s 1.29+ 的原生 sidecar（`restartPolicy: Always`）。本演练只解析内存
> 相关字段，其余字段忽略。

## 对账与余额模型

每个命名空间维护两份用量：

| 字段 | 含义 |
| --- | --- |
| `cluster_used_mib` | 最近一次**已生效**对账快照里的集群已用配额（MiB） |
| `uncounted_mib` | 仍有效、但最新快照未整批计入的预留单占用之和（MiB） |

余额：

```
remaining_mib = quota_mib - cluster_used_mib - uncounted_mib
```

计费语义：

1. **新预留**刚创建时一定不在旧快照里，因此立即计入 `uncounted_mib`，马上从余额
   扣除；对账快照把它列入“已整批计入”后，改由 `cluster_used_mib` 承担，不会重复扣。
2. **新版快照**如果不计入一张**仍有效**的预留单，这笔预留会重新进入
   `uncounted_mib`，即重新扣一次。
3. **旧快照或重复快照**（序号 `<=` 已生效序号）整单拒绝，不改变任何账目；非法单号
   （不存在或属于别的命名空间）也整单拒绝，序号不前进。
4. **撤回已计入的单**只结清单号（`released_mib=0`、`pending_cluster_update=true`），
   `cluster_used_mib` 保持不变，等新快照更新；**撤回未计入的单**立即归还 MiB。
5. **对账发现超额**（余额为负）时快照照常生效（集群数字是事实），但保留全部原单，
   并且余额为负使任何新预留都被拒绝，直到后续快照把用量降回配额内。
6. **并发一致性**：快照替换、预留、撤回、默认值调整都持有同一把命名空间锁，每次
   操作以生效时的同一份实占与预留记录为准。预留响应里的余额也是记账那一刻的
   原子结果，不会读到别的请求造成的中间态。
7. **复杂度**：余额 = 三个整数相减，`uncounted_mib` 和 `active_count` 增量维护，
   查询余额与受理新单都 **O(1)**，不逐单扫描。

### 对账请求

```http
POST /namespaces/{namespace}/reconcile
Content-Type: application/json

{
  "snapshotSeq": 7,
  "clusterUsedMiB": 712,
  "countedReservationIds": ["<预留单号>", "..."]
}
```

- `snapshotSeq`：采样序号，整数 ≥ 1，必须严格大于该命名空间上次生效的序号。
- `clusterUsedMiB`：该采样时刻集群 ResourceQuota 的已用内存（整数 MiB ≥ 0）。
- `countedReservationIds`：用量**已整批**计入 `clusterUsedMiB` 的预留单号列表。
  仍有效的单会被标记为已计入；已撤回的单只作为历史出现在 `ignored_released_ids`，
  不会被复活。

返回：

```json
{
  "namespace": "team-a",
  "snapshot_seq": 7,
  "previous_snapshot_seq": 6,
  "cluster_used_mib": 712,
  "counted_reservation_ids": ["…"],
  "ignored_released_ids": [],
  "settled_released_ids": ["…"],
  "counted_reservations": 1,
  "uncounted_reservation_ids": ["…"],
  "uncounted_reservations": 1,
  "uncounted_mib": 256,
  "quota_mib": 1024,
  "remaining_mib": 56,
  "over_mib": 0,
  "over_quota": false
}
```

错误：

- `409 stale_snapshot`：重复（`snapshot_seq == last_snapshot_seq`）或过旧
  （`snapshot_seq < last_snapshot_seq`），`detail.kind` 区分 `duplicate` / `stale`。
- `422 unknown_reservation_ids`：快照列出的单号不存在或属于其他命名空间。
- `404`：命名空间不存在。

快照列号的含义：

- `counted_reservation_ids` / `ignored_released_ids`：本次快照中**仍有效**、
  已计入集群用量的单号；后者是同时列出但已撤回的单号（只展示，不复活）。
- `settled_released_ids`：早先“已计入后撤回”的单号，本次新快照生效后其集群用量
  已被新数字取代，结清完成。
- `uncounted_reservation_ids`：当前仍有效、未被本次快照计入的单号（会被重复扣
  余额），按 O(1) 集合维护。

撤回接口对已计入的单返回 `released_mib=0`、`counted_when_released=true`、
`pending_cluster_update=true`；对未计入的单返回实际归还量。


## 内置命名空间

| 命名空间 | 配额（MiB） | 默认容器请求（MiB） |
| --- | --- | --- |
| `team-a` | 1024 | 128 |
| `team-b` | 512 | 64 |

数据保存在进程内存中，重启即重置（演练用途）。

## 用 Docker Compose 启动

```bash
docker compose up -d --build
# 交互式文档
open http://localhost:8000/docs
```

健康检查：`GET http://localhost:8000/health`

## 接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/namespaces` | 两个命名空间的配额、集群用量、未计入预留、余额、默认值与版本 |
| GET | `/namespaces/{ns}` | 单个命名空间状态（不存在返回 404） |
| PUT | `/namespaces/{ns}/default-memory` | 在线调整默认值，body：`{"defaultMemoryMiB": 256}` |
| POST | `/namespaces/{ns}/reconcile` | 提交对账快照，幂等序、旧/重复快照 409、非法单号 422 |
| POST | `/reservations` | 提交一批 Pod，整批预留或整批拒绝（超额返回 409） |
| POST | `/reservations/{id}/release` | 按单号撤回，幂等；已计入的单等待新快照 |
| GET | `/reservations/{id}` | 查询单号详情（含是否已计入/已从快照撤回） |

### 命名空间状态字段

```json
{
  "namespace": "team-a",
  "quota_mib": 1024,
  "used_mib": 968,
  "cluster_used_mib": 712,
  "uncounted_mib": 256,
  "uncounted_reservations": 1,
  "remaining_mib": 56,
  "over_mib": 0,
  "default_memory_mib": 128,
  "default_version": 1,
  "active_reservations": 2,
  "last_snapshot_seq": 7
}
```

`used_mib = cluster_used_mib + uncounted_mib` 为当前从配额中扣除的总量；
`remaining_mib` 为余额；`over_mib` 为超额量（不超额时为 0）。

### 请求示例

```bash
curl -sS -X POST http://localhost:8000/reservations \
  -H 'Content-Type: application/json' \
  -d '{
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
  }'
```

返回：

```json
{
  "reservation_id": "…",
  "namespace": "team-a",
  "pod_count": 2,
  "reserved_mib": 656,
  "quota_mib": 1024,
  "remaining_mib": 368,
  "default_memory_mib": 128,
  "default_version": 1
}
```

（第一个 Pod 两个容器都缺省 → 128+128=256；第二个 Pod 应用容器之和 300，
init 最大 400，取 400；合计 656 MiB。）

## 从预留到对账的完整示例

假设 `team-a` 配额 1024 MiB，当前无任何用量。

```bash
BASE=http://localhost:8000

# 1) 预留一批 300 MiB —— 新单未进集群，先按“未计入”扣余额
RID=$(curl -sS -X POST "$BASE/reservations" \
  -H 'Content-Type: application/json' \
  -d '{"namespace":"team-a","pods":[{"containers":[{"name":"app","resources":{"requests":{"memory":300}}}]}]}' \
  | jq -r .reservation_id)
# => remaining_mib = 724

# 2) 查询：集群用量 0，未计入 300，余额 724
curl -sS "$BASE/namespaces/team-a" | jq '{cluster_used_mib,uncounted_mib,remaining_mib}'

# 3) 发布后集群已用配额 300，且整批已包含该预留单：对账序号 1
curl -sS -X POST "$BASE/namespaces/team-a/reconcile" \
  -H 'Content-Type: application/json' \
  -d "{\"snapshotSeq\":1,\"clusterUsedMiB\":300,\"countedReservationIds\":[\"$RID\"]}" | jq
# => 不再重复扣：cluster_used_mib=300, uncounted_mib=0, remaining_mib=724

# 4) 重复提交序号 1：拒绝，账目不变
curl -sS -X POST "$BASE/namespaces/team-a/reconcile" \
  -H 'Content-Type: application/json' \
  -d '{"snapshotSeq":1,"clusterUsedMiB":0,"countedReservationIds":[]}' | jq .detail
# => {"error":"stale_snapshot","kind":"duplicate",...}，HTTP 409

# 5) 撤回一张已计入的单：只结清单号，余额不动
curl -sS -X POST "$BASE/reservations/$RID/release" | jq
# => released_mib=0, pending_cluster_update=true, remaining_mib=724

# 6) 集群回收后提交序号 2：用量降为 0，预留单结清
curl -sS -X POST "$BASE/namespaces/team-a/reconcile" \
  -H 'Content-Type: application/json' \
  -d '{"snapshotSeq":2,"clusterUsedMiB":0,"countedReservationIds":[]}' | jq
# => settled_released_ids 含该单，remaining_mib=1024
```

### 新版快照漏掉一张仍有效的单

```bash
RID=$(... 再预留 200 ...)
# 序号 3：计入该单
curl -sS -X POST "$BASE/namespaces/team-a/reconcile" -H 'Content-Type: application/json' \
  -d "{\"snapshotSeq\":3,\"clusterUsedMiB\":200,\"countedReservationIds\":[\"$RID\"]}"
# 序号 4：集群只有 100 且未列出该单 -> 该单重新扣 200
curl -sS -X POST "$BASE/namespaces/team-a/reconcile" -H 'Content-Type: application/json' \
  -d '{"snapshotSeq":4,"clusterUsedMiB":100,"countedReservationIds":[]}'
# => uncounted_mib=200, remaining_mib=1024-100-200=724
```

### 对账发现超额

```bash
# 集群已用 1000，另有未计入预留 200 -> 余额 -176
curl -sS -X POST "$BASE/namespaces/team-a/reconcile" -H 'Content-Type: application/json' \
  -d '{"snapshotSeq":5,"clusterUsedMiB":1000,"countedReservationIds":[]}'
# => over_quota=true, over_mib=176；原单保留
#
# 注：第 4 步之后 remaining_mib=724（集群 100 + 漏单重扣 200）。本例中的
# “未计入预留 200”指的就是这张被新快照漏掉的单：余额 1024-1000-200=-176。


# 新预留被拒绝（HTTP 409），detail.remaining_mib 为负数
curl -sS -X POST "$BASE/reservations" -H 'Content-Type: application/json' \
  -d '{"namespace":"team-a","pods":[{"containers":[{"name":"x","resources":{"requests":{"memory":1}}}]}]}'
```

## 一键演示

服务启动后执行（含正常预留、超额整批拒绝、默认值调整、撤回与重复撤回、并发抢占，
以及对账：计入不重复扣、旧/重复快照拒绝、漏单重扣、撤回已计入单、超额拒新单）：

```bash
./demo.sh
# 也可指向其他地址：BASE_URL=http://127.0.0.1:8000 ./demo.sh
```

## 本地开发与自测（不用 Docker）

```bash
python3 -m venv --without-pip .venv   # 系统缺 pip 时先引导 pip
.venv/bin/python -m pytest -q
```

## 目录结构

```
mem-reservation/
├── app/
│   ├── main.py        # FastAPI 路由与错误映射
│   ├── models.py      # 请求/响应模型、MiB 解析、Pod 计费规则
│   └── store.py       # 命名空间状态、每命名空间异步锁、预留/撤回/对账逻辑
├── tests/test_api.py  # 26 个功能与并发测试
├── demo.sh            # 可直接调用的端到端演示
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```
