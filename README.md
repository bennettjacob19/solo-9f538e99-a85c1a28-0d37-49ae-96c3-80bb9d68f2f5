# logops —— SQLite 日志归档运维页

场景：旧部署日志已经删了，但 SQLite 库文件没变小——因为库是 `journal_mode=WAL`、`auto_vacuum=NONE`，
删行只把页放进 freelist，文件不会回收。本服务提供一个 Flask 单实例运维页，在线上把库**重建并换库**，
把空闲页真正还给文件系统，同时保证换库期间**日志查询和追加都不中断、已确认的日志不丢不重**。

## 快速启动

```bash
docker compose up --build
# 浏览器打开 http://localhost:8080
```

首次启动会把 `sample/logs.db` 种进数据卷（`sample/` 是样例库：WAL、`auto_vacuum=NONE`、
800 行有效日志 + 635 个空闲页、主文件约 2.9 MiB）。

想用小配额完整演示「队列满 → ERROR 预留 → 超时/限流退回 → 恢复」，用 demo 覆盖文件启动
（待写上限 10 条、ERROR 预留 3 条、排队超时 4s，并把瘦身 catch-up 的真实停写窗口延长到 6 秒）：

```bash
docker compose -f docker-compose.yml -f docker-compose.demo.yml up --build
# 另开终端跑脚本化实测（容器内：docker compose exec logops \
#   python scripts/demo_queue.py --base-url http://127.0.0.1:8080）
python3 scripts/demo_queue.py --base-url http://localhost:8080
```

不装 Docker 也可以直接跑：

```bash
python3 -m pip install flask waitress
python3 scripts/make_sample_db.py sample       # 已附带，可用来自检/重建样例
LOGOPS_DATA_DIR=$PWD/data LOGOPS_SEED_DB=$PWD/sample/logs.db python3 scripts/entrypoint.py
# 另一个终端：python3 scripts/demo_queue.py --spawn
```

## 页面能做什么

* **写入队列面板**：实时显示待写条数 / 上限、待写批次、队列中全 ERROR 批次与占用预留条数、
  写入中条数，以及排队超时 / 限流 / 满队拒绝 / 开写后未知的累计计数；表格列出最近 50 条退回或
  拒绝记录（时间、来源 form/api、原因、条数、request_id、内容），页面每 1.5s 轮询 `/api/queue`
  自动刷新；面板表单可直接改全部队列参数（运行时生效，重启回到环境变量/默认值）。
* **磁盘占用**：主库、`-wal`、`-shm`、`-journal`、临时文件分别列字节数，以及合计；并显示
  `page_count × page_size`、`freelist_count`、`journal_mode`、`auto_vacuum`、行数与最大 id。
* **发起瘦身**：可选 `INCREMENTAL` / `FULL` / `NONE` 的新库布局；可勾选「换库前暂停」。
* **暂停 / 继续**：暂停发生在**新库已备好、尚未换库**的时刻。暂停期间查询与追加照常走旧库；
  只有真正「继续」后的补增量 + 换库阶段会有一次写入停顿，停顿期间的批次在共享队列里排队。
* **仅合并 WAL**：不重建库，只是 checkpoint + 截断 WAL（用于 WAL 比库里数据还大的情况）。
* **日志查询 / 追加**：按级别、全文（message/request_id/source）过滤；表单追加带 request_id 去重，
  与 `POST /api/logs` 共用同一个批次队列。

## 写入队列与 ERROR 预留（停写保护）

瘦身的 `catchup → swap` 阶段会用一个 FIFO 屏障把唯一的 writer 线程停住（先把屏障前已入队的批次
全部 COMMIT，再停在屏障上做增量拷贝与原子换库）。新增的 `logops/queue.py::BatchQueue` 就是这个
共享批次队列：**追加表单（`POST /logs`，单条即一批）和 `POST /api/logs`（一个 records 数组即一批）
走同一个队列、同一套配额与退回规则**。

### 配额与 ERROR 预留规则

配置两个核心量（按**日志条数**计，不是批次数）：

* `max_pending=M`：待写队列（状态 `queued`、尚未开写）的总条数硬上限；
* `error_reserved=R`：为全 ERROR 批次保护的预留条数，`0 ≤ R ≤ M`。

准入规则（`BatchQueue.admit`）：

1. **普通通道**：任何非「合格紧急 ERROR 批」的批次——包括 INFO/WARN/DEBUG、**混合级别批次**、
   超过 `R` 条的全 ERROR 批、以及队列里已有全 ERROR 批时新来的全 ERROR 批——只能用普通通道，
   已排队普通条数 + 本批条数 `≤ M - R`。
2. **ERROR 预留通道**：当且仅当本批**全部是 ERROR**、批大小 `n ≤ R`、且当前待写队列里**没有
   全 ERROR 批次**时，走预留通道，保证排入（普通流量被挡在 `M-R` 之外，因此即使普通通道已填满，
   这一批 `n ≤ R` 也一定放得下，总数恰好不超过 `M`）。
3. 准入时容量不足直接抛 `QueueFull(reason=queue_full)`，**不占名额**，HTTP 503 + `retryable`，
   表单渲染失败页并在运维页事件表留痕。

### 开写前退回 / 开写后未知

* 批次入队后带 `queue_deadline = enqueued + queue_timeout`。worker 每次取批、以及停在暂停屏障
  期间每 0.1s 的 reaper 都会检查：到期仍未开写 → 整批标记 `returned(queue_timeout)`，从队列摘除、
  **立即释放名额**，提交方收到 `BatchReturned`（API 503 带 `reason`；表单渲染带原因和预填重试
  表单的失败页）。
* worker 开写前还要过令牌桶速率闸（`rate_per_sec` 批/秒、`rate_burst` 突发，`0` 关闭）。
  拿不到令牌 → 整批 `returned(rate_limited)`，同样立即释放名额、提示重试。
* 被退回的批次在 worker 任务里带着终态标记；屏障恢复、任务被取出时直接跳过——**恢复写入后也绝不
  执行被退回的批次**（有测试与实测断言其 request_id 永远查不到）。
* 批次一旦进入 `writing`，worker 同步执行整批 `BEGIN IMMEDIATE → 逐条 INSERT OR IGNORE → COMMIT`
  （任何一条失败则整批 ROLLBACK）。若提交方在开写后超过 `write_timeout` 还没等到确认，收到
  `WriteOutcomeUnknown`（API `code=outcome_unknown`，表单提示「结果未知」）；此时批次可能仍在
  提交，调用方用同一 `request_id` 重发即可，UNIQUE 约束去重。
* 队列里剩余批次严格按入队 FIFO 由单 writer 顺序写入；**整批 COMMIT 返回后**才对提交方报成功。
  `request_id` 的 UNIQUE + `INSERT OR IGNORE` 保证重试/跨换库不重。

### 与瘦身的衔接（队列满也能换库）

`SlimController._catch_up` 仍调用 `store.suspend_writes()`，但现在它是向 `BatchQueue` 投一个
暂停屏障并等 worker 停稳：屏障前的批次先提交完，屏障后的批次（含满队时新到的批次）留在队列里。
catch-up 拷贝、行数比对、`os.replace` 换库、重开 writer 都在 worker 停放期间完成；`_swap` 的
`finally` 里 `resume_writes()` 放行，剩余批次按原顺序写入**新库**。配额只影响准入，不影响屏障：
**即使队列已经满了，瘦身照样能停写、换库并恢复追加**（见 `tests/test_queue.py` 的
`SlimFullQueueIntegrationTest` 与 demo S1）。

### 配置项

| 环境变量 | 默认 | 含义 | 运行时 API/页面字段 |
| --- | --- | --- | --- |
| `LOGOPS_QUEUE_MAX_PENDING` | `20000` | 待写总条数上限 `M` | `max_pending` |
| `LOGOPS_QUEUE_ERROR_RESERVED` | `2000` | ERROR 预留条数 `R`（≤ M） | `error_reserved` |
| `LOGOPS_QUEUE_TIMEOUT` | `30` | 开写前排队超时（秒） | `queue_timeout` |
| `LOGOPS_WRITE_TIMEOUT` | `20` | 开写后等确认超时（秒，超时报结果未知） | `write_timeout` |
| `LOGOPS_WRITE_RATE_PER_SEC` | `0` | 开写速率令牌桶（批/秒，0=关） | `rate_per_sec` |
| `LOGOPS_WRITE_RATE_BURST` | `1` | 令牌桶突发批次数 | `rate_burst` |
| `LOGOPS_WRITE_DELAY_MS` | `0` | 自检钩子：每批开写后额外延迟 ms（复现未知超时） | `write_delay_ms` |
| `LOGOPS_CATCHUP_HOLD_SECONDS` | `0` | 自检钩子：延长 catch-up 停写窗口秒数 | 仅环境变量 |
| `LOGOPS_WAITRESS_THREADS` | `32` | waitress 工作线程数 | 仅环境变量 |

运行时改配置：`POST /api/queue/config`（JSON，只传要改的键；校验失败 400），或运维页队列面板
的表单（`POST /queue/config`，302 回页 + flash）。运行时配置不写盘，容器重启以环境变量/默认值为准。


## 瘦身流程（为什么这样设计）

```
snapshot   记录 max_id → VACUUM INTO logs.db.next      （读写照常，最耗时的部分）
ready      新库就绪。可无限期暂停，值班员继续查询/追加  （暂停点）
catchup    短暂挂起写入 → 把 id>max_id 的行 INSERT OR IGNORE 进新库 → 行数比对
swap       checkpoint 旧库 → os.replace(.next → logs.db) → 重开写入连接 → 删旧 WAL/shm
verify     quick_check + 行数复核 → 记录释放的字节
```

关键点：

* **空闲页回不来**：`VACUUM INTO` 写的是全新页，旧库的 freelist 页根本不会出现在新库里；
  换库后旧文件（含 WAL）被删除，占用真正归还文件系统。默认新库设 `auto_vacuum=INCREMENTAL`，
  以后删日志可用 `PRAGMA incremental_vacuum` 小步回收。
* **不丢**：写入只经队列的单一 writer 线程，HTTP 返回 2xx 表示整批已 `COMMIT`（`synchronous=FULL`）。
  catch-up 先经暂停屏障停写、再拷、再原子 rename；屏障前的批次先提交，屏障后的批次留在
  `BatchQueue` 里等待，不会因停写失败；开写前超时/限流的批次整批退回且永不执行，开写后超时则
  报结果未知、靠 request_id 重发去重（详见上一节）。
* **不重**：`request_id` 有 UNIQUE 约束，插入用 `INSERT OR IGNORE` 且 id 原样复制；catch-up 可重复执行。
  客户端超时后可用同一 `request_id` 重发。
* **读不断**：读用独立只读连接。换库前用一个读写闸门（`reader_scope` / `begin_maintenance_exclusive`）
  排空在途读，rename 只有毫秒级；暂停期间读完全不经过该闸门。
* **中断可恢复**：`slim-state.json` 每次相位转换都 fsync。`pending_swap` 在 rename 之前写、之后清，
  所以重启时能区分「还没换」和「已经换完但没来得及记」。重启后：
  * 新库存在 → 显示 `interrupted`，点「继续」从 catch-up 接着做；
  * 已换完（无 `.next`）→ 显示 `verify` / `finish_only`，点「开始」只做收尾校验；
  * 任何情况下后台先 `quick_check` 当前生效库；坏文件不会被当作生效库。
* **换库失败不影响服务**：`_run` 的异常路径会重开 writer、解除停写，旧库继续可用；
  日志里 `failed` + `resumable=true`，可直接重试。

## 实测（本次队列改造）

### 1. 自动化测试：31 个全部通过

```
$ python3 -m unittest discover -s tests
Ran 31 tests in 6.3s — OK
```

原有 13 个测试（幂等追加、批量部分重复、文件统计、WAL 收缩、瘦身回收、暂停期间追加、
id 序列跨换库、4 个进程内崩溃恢复、注入失败重试、6 写线程 × 120 条 + 3 读线程跨换库
720 条确认写入 0 丢 0 重）全部保持通过。

新增 `tests/test_queue.py` 共 18 个测试，覆盖：

* 配额策略：普通通道填满 `M-R` 后 `queue_full`；普通通道满时 3 条全 ERROR（=R）仍经预留通道
  排入（总计 M）；已有全 ERROR 批次后第二个 ERROR 批按普通批被拒；混合 `[INFO,ERROR]` 算普通批；
  超 R 的全 ERROR 批算普通批；`R=0` 关闭预留；配置校验。
* 生命周期：停写期间排队超时 → `BatchReturned(queue_timeout)`、名额立即释放、恢复后该批仍不执行、
  同 request_id 重试成功；注入全拒限流器 → `rate_limited` 整批退回且不落库、关闸重试成功；
  暂停下按 admission 顺序入队、恢复后 id 严格递增（FIFO）；整批 3 条提交 + 整批同 rid 重发全
  duplicate；`write_delay_ms=700 + write_timeout=0.3` 时调用方收到 `WriteOutcomeUnknown`，
  延迟批次仍提交，同 rid 重发去重。
* 集成：`M=6/R=2` 满队列下启动带 2s catch-up hold 的瘦身——4 普通批占满普通通道、第 5 普通批与
  第二个 ERROR 批被拒、2 条全 ERROR 预留批排入；瘦身 `done`、6 条排队记录全部落库各 1 行、
  被拒 rid 不存在、`freelist_count=0`、`.next` 消失。
* HTTP（Flask test client）：`/api/queue`、`/api/stats` 含 queue、运维页含面板；API 200/400 契约；
  运行时配置更新与 400 校验；满队时 API 503 `reason=queue_full` 与表单 503 页面含「队列已满」；
  表单超时失败页含「排队超时」、预填 request_id 与重试按钮。

### 2. 真实 HTTP 端到端脚本：74 项断言全过

`scripts/demo_queue.py` 只用标准库，两种方式都实跑过：

```
$ python3 scripts/demo_queue.py --spawn            # 自建样例+拉起 entrypoint，全流程
RESULT: 74 passed, 0 failed — ALL DEMO CHECKS PASSED   （退出码 0）

# 用与 docker-compose.yml + docker-compose.demo.yml 合并后完全相同的环境启动服务，
# 再以 base-url 模式打真实 HTTP（等价于容器内 exec 跑脚本）：
$ python3 scripts/demo_queue.py --base-url http://127.0.0.1:8098
RESULT: 74 passed, 0 failed — ALL DEMO CHECKS PASSED
```

五个场景的实测结果（关键时序为真实测量值）：

| 场景 | 操作 | 实测结果 |
| --- | --- | --- |
| S1 预留+满队+瘦身 | `M=10/R=3`；瘦身 catch-up 停写中先排 7 条普通批（占满 `M-R=7`），再发第 8 普通批、3 条全 ERROR 批、第 2 个 ERROR 批、表单溢出 | 第 8 普通/第 2 ERROR/表单均立即 **503 queue_full**；3 条全 ERROR 经预留通道排入；瘦身 `done`；7+3 条恢复后全部 200 且各 1 行；3 个被拒 rid 全程查无此行；队列归零 |
| S2 排队超时 | `queue_timeout=2s`，停写窗口 hold 6s；3 个 API 批 + 1 个表单批在停写中排队 | 4 批均在入队约 **2.0s** 后收到 **503 queue_timeout**（表单页含「排队超时」与预填 rid）；停写期间与瘦身恢复后两次查询均为空（**退回批未执行**）；随后同 rid 重试：API 200、表单 302，各恰好 1 行 |
| S3 限流 | `rate_per_sec=0.5, burst=1`，停写中排 4 批 | 恢复瞬间令牌桶突发只放 1 批（200），其余 3 批立即 **503 rate_limited** 且不落库；`rate_per_sec=0` 关闸后同 rid 重试全部 200，4 个 rid 最终各 1 行 |
| S4 开写后超时 | `write_timeout=1s, write_delay_ms=2500` | 调用方在 **1.0s** 收到 **503 outcome_unknown**（早于 2.5s 写入完成）；轮询确认延迟批次随后 COMMIT（id=6019）；关掉延迟后同 rid 重发 `duplicates=1`、库中仍 1 行；`write_unknown` 计数 +1 |
| S5 运维页 | 恢复后表单成功提交；GET `/` 与 `/api/queue` | 表单 **302 → /**；运维页 200（约 43 KB）含队列面板/退回表/轮询脚本；`/api/queue` 计数、配置、事件流完整；服务端渲染的退回行含时间/来源/原因徽标/rid |

另外用 curl 对默认 compose 配置（`M=20000/R=2000`）的服务做了人工核对：`/healthz` 200、
`/api/queue` 默认值正确、`/` 与 `/static/style.css` 200、表单 POST 302 且行落库（id 接续样例
max id=6000 → 6001）、`POST /queue/config` 表单改参 302 且限流器立即按新 burst=3 生效、
非法 `error_reserved>max_pending` 返回 400、API 重发同 rid `duplicates=1`，服务日志无 traceback。

### 3. 真实进程级崩溃恢复（新队列栈下复跑）

`/tmp/crash_check.py`（等价 README 原故障注入流程）以 `LOGOPS_FAULT_AT=after_snapshot`
启动真实 `entrypoint.py`：进程以 **42** 硬退出、`logs.db.next` 已生成；重启后 `/api/slim`
为 `interrupted`；中断期间追加 `crash-recover-1`（id=6001）；POST 继续后 `done`，
**801 行、`freelist_count=0`、`.next` 已消费、该 rid 恰好 1 行、队列 pending=0、重启日志无
Traceback**，13 项断言全过。

样例库在本轮实测中再次瘦身：`3,051,520 B → 446,464 B`（801 行，含恢复期间追加的 1 条），
`freelist_count` 635 → 0，`auto_vacuum` 0 → 2，`journal_mode=wal`。

### 4. Docker Compose 核对

本交付环境**没有 Docker CLI / daemon**（已确认无 `docker` 可执行文件与 `/var/run/docker.sock`），
因此未能在本机执行 `docker compose up`。已完成的等价核对：

* `docker-compose.yml` 与 `docker-compose.demo.yml` 通过 YAML 解析，服务/端口/健康检查/环境变量
  完整；按 compose 合并规则合并后的 demo 环境为 `M=10/R=3/queue_timeout=4/hold=6`；
* 用**与合并后完全一致的环境变量**直接启动 `scripts/entrypoint.py`（即容器 CMD），再以
  `demo_queue.py --base-url` 打真实 HTTP，74/74 通过——容器内的运行时行为与该方式相同；
* 镜像无需新增依赖（队列与 demo 脚本均为标准库；`Dockerfile` 已 `COPY logops` 与 `scripts`）。

发布目标机上请按下面「待补」第一条跑一次真实 compose 演示。

## 接口

```
POST /api/logs                     {"records":[{"request_id":"r-1","level":"INFO","message":"..."}]}
GET  /api/logs?q=&level=&limit=&offset=&request_id=
GET  /api/stats                    # 内含 stats.queue
GET  /api/queue                    # 待写条数/批次、ERROR 预留、计数、限流器、最近退回原因
POST /api/queue/config             # {"max_pending":..,"error_reserved":..,"queue_timeout":..,
                                   #  "write_timeout":..,"rate_per_sec":..,"rate_burst":..,"write_delay_ms":..}
POST /api/queue/returns/clear
POST /queue/config                 # 运维页表单版（302 回首页 + flash）
POST /queue/returns/clear          # 运维页表单版
GET  /api/slim
POST /api/slim                     {"auto_vacuum":"INCREMENTAL","pause_before_swap":false,"resume":true}
POST /api/slim/pause | /api/slim/continue
POST /api/wal/checkpoint
GET  /healthz
```

写入错误码（HTTP 503，均 `retryable:true`）：`code=queue_full` / `reason=queue_full`（准入拒绝，
未占名额）；`code=batch_returned` + `reason∈{queue_timeout,rate_limited}`（开写前整批退回，
永不执行）；`code=outcome_unknown`（开写后确认超时，可能已提交，用同 request_id 重发）。

## 已知限制 / 待补

* **单实例**：换库逻辑假设只有一个属主进程。不要给 compose 服务扩到 >1 副本；
  若需多副本，应改为「外部编排 + 只读副本重建」，而不是就地 rename。队列也在进程内，
  多副本各自独立配额，不适用本方案。
* **真实 Docker 演示待目标机执行**：交付沙箱无 Docker CLI/daemon，本次只做了 compose YAML 校验
  和「合并后等价环境 + entrypoint + 真实 HTTP 脚本」验证（74/74）。请在目标机执行
  `docker compose -f docker-compose.yml -f docker-compose.demo.yml up --build`，
  打开 `http://localhost:8080` 观察队列面板，并 `docker compose exec logops python
  scripts/demo_queue.py --base-url http://127.0.0.1:8080` 复跑 74 项断言；
  再用 `LOGOPS_FAULT_AT=after_snapshot` 走一遍进程崩溃恢复。
* **运行时队列配置不持久化**：运维页/`/api/queue/config` 的修改立即生效但不写盘，重启恢复为
  `LOGOPS_QUEUE_*` 环境变量或默认值。若需要页面改配后跨重启保留，可把配置写到
  `queue-config.json`（当前未做）。
* **限流是开写前拒绝式负载 Shedding**：令牌桶在 worker 取批时非阻塞判定，拿不到令牌就整批退回
  （而不是排队等令牌），因此极低速率 + 突发多批时会有一批以上收到 `rate_limited`，由调用方退避
  重试；没有内置指数退避/重试客户端。表单场景由值班员手动重试。
* **队列等待占用 HTTP 工作线程**：一个已准入批次的 HTTP 请求会阻塞到整批提交或退回；waitress
  默认 32 线程（`LOGOPS_WAITRESS_THREADS` 可调）。超长排队超时 + 高并发时需相应调大线程数，
  或让 API 客户端改用异步轮询（当前未提供批次 id 轮询接口）。
* **catch-up 是行级拷贝**：补增量时间与「快照后新写入量」成正比。日志写入极快时，
  停写窗口会变长；生产上可改为「两次快照 + 短 catch-up」或直接短暂停写做 `VACUUM`。
* **旧库删除后无法回滚**：rename 成功后旧文件立即删除。若要保留回滚点，可加 `--keep-old`
  把旧文件改名保留 N 天（当前未做）。
* **暂停只在换库前的控制器层面**：`snapshot` 阶段不接受「换库前暂停」（它本来就不阻塞读写）；
  队列级停写只发生在 catch-up 屏障（本次新增的 `LOGOPS_CATCHUP_HOLD_SECONDS` 仅为演示/自检钩子，
  生产保持 0）。
* **磁盘余量**：重建期间新旧两个文件同时存在，需要约 2× 库大小 + WAL 的空间，未做预检查。
* **认证**：运维页无登录（本次仅为 flash 增加了进程/数据目录内的 `secret_key`），默认只适合
  内网/反代后使用；上线前应加鉴权与反代访问控制。
* **事件环形缓冲**：`/api/queue` 的 `recent_returns` 只保留最近 50 条退回/拒绝事件且在内存中，
  重启清空；审计需求应落到日志表或外部日志系统。
