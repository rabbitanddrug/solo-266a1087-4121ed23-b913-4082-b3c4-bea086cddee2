# barcode-allocator — 单机领号服务

打标工位凭**送检单号 + 试片数**领一段连续条码，用于抽检试片按切割顺序贴码（补打用原号）。

- 不同单的号段并发领用也不重叠（进程内锁串行化，先刷盘后改内存）；
- 同单重试取回原号段（幂等）；片数改了报 `409` 冲突（**待落盘阶段改片数同样 409**）；
- 领号先写本地 WAL 并 `fsync`，**刷盘成功才回执**；
- 崩溃恢复重放 WAL；末尾半条记录截断忽略、不算领用，恢复后照常接单；
- **磁盘忙时的待落盘背压**：限制同时“已受理、等 WAL 落盘”的新单数（正在写盘的也算，每个单号占一个名额），上限由 `MAX_PENDING_CLAIMS` 配置（Compose 已设为 4）。有空位才接单；满额时对**其他新单立即回可重试的 `503`**，不占条码、不写 WAL；
- 待落盘的同单同片数重传：默认**等原回执**并拿回同一号段（只刷一次盘）；也可带 `Prefer: respond-async` 立即收到 `202`“已受理、稍后重试”；
- **查号不等写盘**：`GET /v1/claims/{order_id}` 按状态返回 `issued`（已领号段）/ `pending`（已受理待落盘）/ `404 not_accepted`（未受理）；
- 工位断线不影响服务端写盘：仍待落盘的单继续占原名额，落盘后号段照常可查；
- 挂原卷（bind mount 的 `./data`）重启：已落盘的单仍用原号补打；被 503 拒过的新单（从未写 WAL）重启后可正常再领。

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build -d
curl localhost:8080/healthz
curl -s localhost:8080/v1/state | python3 -m json.tool   # 看 capacity.max_pending
```

服务在 `localhost:8080`，WAL 落在 `./data/allocator.wal`（bind mount，方便演示脚本直接构造半条记录）。`restart: unless-stopped` 保证崩溃后自动拉起；`docker compose restart allocator`（或宿主机重启）是“挂原卷重启”，`./data` 里的 WAL 原样保留。

上限在 `docker-compose.yml` 的 `MAX_PENDING_CLAIMS: "4"` 调整（也接受别名 `MAX_PENDING` / `PENDING_LIMIT` / `MAX_PENDING_WRITES`；`0` = 不限制）。

### 本地（无 Docker）

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
examples/local_server.sh start     # 自带重启循环，模拟 restart: unless-stopped；同样导出 MAX_PENDING_CLAIMS=4
examples/local_server.sh stop
```

> 本仓库的开发/验证沙箱没有 docker 二进制与 daemon，Compose 未在本机实际执行；已用 `examples/local_server.sh`（相同环境变量、相同 uvicorn 启动方式）跑通全部测试与四个演示。有 Docker 的机器上 `docker compose up --build -d` 即可。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/v1/claims` | 领号。body: `{"order_id","count","station"?}`；落盘成功返回 `200 {"order_id","start","end","count","status":"issued","replayed","wait_ms","fsync_ms",...}`；同单同数幂等返回原号段（`replayed:true`），同单不同数返回 `409`；待落盘上限满时新单立即 `503`（带 `Retry-After: 1`，`detail.error="capacity_exceeded"`、`detail.retryable=true`）；待落盘同单同数重传默认等原回执，带 `Prefer: respond-async` 则立即 `202` + `status:"pending"` |
| `GET` | `/v1/claims/{order_id}` | 查号，**不等待写盘**。已落盘：`200` 含 `start/end/count` 与 `status:"issued"`；已受理待落盘：`200` 含 `status:"pending"`、`state:"accepted_pending"`（暂无号段）；未受理/不存在：`404`，`detail.status="not_accepted"` |
| `GET` | `/v1/state` | `next_start`、全部号段、`capacity`（`max_pending`/`pending_current`/`pending_orders`）、启动恢复信息 |
| `GET` | `/metrics` | 实际 `fsync_count`、领号/重放/冲突/受理/503 拒绝计数、`pending_limit`/`pending_current`、最近领号耗时明细 |
| `POST` | `/admin/fsync-delay` | `{"ms": N}` 运行时设置 fsync 前的人为延时（模拟慢盘，演示用） |
| `POST` | `/admin/pending-capacity` | `{"max_pending": N}` 运行时调整待落盘上限（`0`=不限，演示/压测用），返回 `old_max_pending`/`new_max_pending` |
| `GET` | `/healthz` | 健康检查 |

示例：

```bash
curl -X POST localhost:8080/v1/claims \
  -H 'Content-Type: application/json' \
  -d '{"order_id":"SO-2026-0001","count":5,"station":"ST-01"}'
# {"order_id":"SO-2026-0001","start":1,"end":5,"count":5,"status":"issued","replayed":false,...}

# 磁盘忙、名额满时：
curl -i -X POST localhost:8080/v1/claims \
  -H 'Content-Type: application/json' \
  -d '{"order_id":"SO-2026-0002","count":3}'
# HTTP/1.1 503 Service Unavailable
# retry-after: 1
# {"detail":{"error":"capacity_exceeded","limit":4,"pending":4,"retryable":true,...}}

# 查在途单（立即返回，不等 fsync）：
curl localhost:8080/v1/claims/SO-2026-0002
# {"order_id":"SO-2026-0002","status":"pending","state":"accepted_pending","count":3,...}
```

## 待落盘上限与背压语义

服务端为每个进程维护一个**受理注册表 + 名额计数**（`app/allocator.py` 的 `submit_claim`）：

1. 收到领号请求，先查已落盘号段表：命中则走原有幂等重放 / `409`，**不占名额**；
2. 再查在途注册表：
   - 该单号已在途且片数相同 → 重传合并到原任务。默认在该请求线程上等待原任务完成事件，随后拿回**同一个号段**（响应 `replayed:true`，不产生第二条 WAL、不重复 fsync）；带 `Prefer: respond-async` 则立刻返回 `202` 提示稍后重试；
   - 该单号已在途但片数不同 → `409`（`detail.state="pending"`，此时还没有 `existing_range`）；
3. 是全新单号且 `pending_current >= max_pending` → 立即 `503`，**不分配号段、不写 WAL**；工位应按 `Retry-After`/退避重发同一单（被拒单在服务端无任何痕迹，重发按新单受理）；
4. 有名额 → 登记在途任务并占用一个名额，随后由**该请求线程**进入既有的串行分配+WAL fsync 流程；fsync 成功、号段发布到内存后才返回成功回执，并在 `finally` 中释放名额；写盘异常也会释放名额且不烧号（沿用“fsync 失败不烧号段”约定）。

名额从“受理”持有到“落盘完成”，因此**正在写盘的那一单也占名额**；名额计数与 HTTP 连接无关——工位断线只关闭客户端连接，服务端线程仍把 WAL 写完，名额在落盘后才释放（`tests/test_pending_capacity.py::test_client_disconnect_keeps_slot_and_write_completes` 用裸 socket 复现）。

重启后在途注册表为空（纯内存），上限重新生效；只有完整 fsync 的 WAL 记录会被重放为已领号段。于是：已落盘单 → 原号补打；当时被 503 拒绝的单（从未写 WAL）→ 重新领号，号段连续无空洞。

## WAL 格式与一致性约定

每条记录：`MAGIC("WL") | LEN(4B, BE) | JSON payload | CRC32(4B)`。
**一个号段当且仅当其 WAL 记录完整且已 fsync 才算发出**；内存态只是 WAL 的缓存，重启后由 `app/wal.py:scan` 重放重建。恢复扫到第一条不完整/CRC 不符的记录即停，保留此前全部有效记录，打开文件时把撕裂尾部截断，后续追加不会写在垃圾数据之上。

## 演示（中断 + 慢盘并发 + 背压上限）

```bash
python3 examples/demo1_crash_after_fsync.py   # 刷盘后、回执前退出 → 重启重试拿原号段
python3 examples/demo2_torn_wal.py            # WAL 末尾半条 → 截断忽略，原号保留，照常接单
python3 examples/demo3_concurrent_slow_disk.py # 慢盘并发领号：实际刷盘次数 + 各工位等号耗时（503 自动退避重发）
python3 examples/demo4_pending_capacity.py     # 待落盘上限：503 不占条码、三态查号、重传合并、改片 409、断线占名额、重启后续领
```

脚本只用 Python 标准库（demo3/demo4 复用 `examples/common.py`）。默认生命周期命令走 `docker compose stop/start allocator`，可用环境变量覆盖（本地模式）：

```bash
STOP_CMD="examples/local_server.sh stop" START_CMD="examples/local_server.sh start" \
  python3 examples/demo2_torn_wal.py
```

- demo1 依赖演示钩子：请求头 `X-Inject-Crash: after-fsync` 让进程在 fsync 后、回执前 `os._exit(1)`（需 `ENABLE_CRASH_INJECTION=1`，compose 默认开启，生产应关闭）。
- demo2 需要能写宿主机上的 WAL 文件（`WAL_FILE` 环境变量可改路径）。
- demo3 用 `STATIONS` / `FSYNC_DELAY_MS` 调整并发数和慢盘延时；在 cap=4 下 8 工位会收到若干 503，脚本自动退避重发，最终仍是 8 个不同单、8 次 fsync、号段铺满。
- demo4 自动从 `/v1/state` 读取当前上限（无上限时临时设为 4），用 `CAP_DELAY_MS` / `HOLD_DELAY_MS` / `CAP_EXTRA` 调窗口。

### demo4 实测输出（本机，2026-12-09，cap=4、WAL 从归档原卷恢复到 next_start=53）

```
[1] pending cap = 4 (distinct orders awaiting fsync, writer included); next_start before demo = 53
[2] slow disk 400 ms; fire 6 new orders at once
    wave wall 1617 ms; accepted=4 rejected=2
    D4-W...-00   200   53-53      408.3 ms  durable receipt
    D4-W...-01   200   55-55     1212.4 ms  durable receipt
    D4-W...-02   503         -       7.3 ms  retryable, no barcode
    D4-W...-03   200   56-56     1615.0 ms  durable receipt
    D4-W...-04   503         -       7.3 ms  retryable, no barcode
    D4-W...-05   200   54-54      810.7 ms  durable receipt
[3] every rejected order returns 404 not_accepted and burned no number
[4] in-flight order P with 500 ms slow disk: query / dup / 409
    GET while writing -> 200 pending in 1.4 ms (disk hold 500 ms)
    same order count 3->4 while pending -> 409 (count_conflict)
    same order/count retransmit waits for original receipt -> 57-59 (replayed=True)
[5] shrink cap to 1; raw-socket claim then drop the connection
    disconnected D4-D... still occupies the only slot: {... 'order_id': 'D4-D...', 'count': 2, 'station': 'ST-GONE'}
    a fresh order while the disconnected write is pending -> 503 (slot kept)
    disconnected order still persisted -> 60-61
[6] retry the 2 earlier 503 orders with normal disk
    retry D4-W...-04 -> 62-62
    retry D4-W...-02 -> 63-63
[7] verify 8 demo ranges disjoint and contiguous from next_start=53
    53-53, 54-54, 55-55, 56-56, 57-59, 60-61, 62-62, 63-63
PASS demo4: cap=4; 4 admitted in burst, 2 immediate 503s retried later; pending query non-blocking;
            duplicate joined; count change 409; disconnect kept slot and write completed;
            all 8 ranges contiguous and queryable
```

同轮验证：demo1（刷盘后崩溃 → 重启 B 拿原号 103-106、改片 409、C 接 107-108）、demo2（52 字节撕裂尾被识别并截断，`truncated_bytes=52`，C 接 114-115）、demo3（8 工位/cap=4/80ms 慢盘：16 次 503 全部退避重发成功，8 次 fsync，号段 64-99 铺满）均 `PASS`。

## 测试

```bash
python3 -m pytest -q     # 25 passed
```

覆盖：WAL 往返/半条截断/CRC 不符/坏 magic；号段连续、幂等重放不重复刷盘、冲突不写 WAL、重启后重试拿原号段、半条不算领用且恢复后照常领号、fsync 失败不烧号段、16 线程并发号段互不重叠且恰好铺满；API 层的 200/409/422、崩溃注入开关、metrics 与慢盘开关；**新增 `tests/test_pending_capacity.py`（8 项）**：cap 配置（kwarg 与 `MAX_PENDING_CLAIMS`/`MAX_PENDING` 环境别名）、满额立即 503 + `Retry-After` + 不烧号且重试后铺满、pending 查号不等待、同单同数合并原回执且只刷一次盘、pending 改片 409、`Prefer: respond-async` 返回 202、真实 uvicorn 下裸 socket 断线仍占名额且写盘完成、同 WAL 重启后原号补打与被拒单再领、Allocator 层门控 WAL 的名额生命周期。

## 未完成 / 限制

- **Docker 未在本环境实测**（沙箱无 `docker`/`docker compose` 且无 daemon/特权）：Dockerfile、compose YAML 已静态校验；新功能用等价的本地生命周期（`examples/local_server.sh` + 重启循环，相同 `MAX_PENDING_CLAIMS` 环境变量）与真实 uvicorn + 裸 socket 场景跑通，四个演示与 25 项测试全绿。在有 docker 的机器上 `docker compose up --build -d` 后可直接跑同一批脚本。
- 单进程单实例设计：号段一致性依赖进程内锁 + 本地 WAL 文件，**不能扩副本**；多机/高可用需要外置存储或主备，未实现。待落盘名额也是进程内计数，重启即清空（与“只有 fsync 过的单才算已受理”一致）。
- WAL 只增不减：没有快照/压缩，长期运行文件会变大（恢复耗时线性增长）；号段也不回收。
- 每次领号一次 fsync，无 group commit：慢盘下吞吐 ≈ 1/延时（demo3 实测 8 笔 667ms）。待落盘上限保护的是内存/排队规模与工位重试风暴，不改变串行刷盘的吞吐；如需更高吞吐可批量刷盘，但回执时延分布会变。
- 崩溃注入钩子（`X-Inject-Crash`）、`/admin/fsync-delay` 与 `/admin/pending-capacity` 是演示/运维接口，生产部署应关闭注入（`ENABLE_CRASH_INJECTION=0`）或加鉴权；当前服务整体无认证，默认只绑定可信网络。
- 容器内以 root 运行（方便写 bind mount 的 `./data`）；如需降权，自行调整 `Dockerfile` 并处理目录属主。
- metrics 存内存，重启清零；`/v1/state` 全量返回号段表，单量特别大时不适合频繁拉取。
