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

不装 Docker 也可以直接跑：

```bash
python3 -m pip install flask waitress
python3 scripts/make_sample_db.py sample       # 已附带，可用来自检/重建样例
LOGOPS_DATA_DIR=$PWD/data LOGOPS_SEED_DB=$PWD/sample/logs.db python3 scripts/entrypoint.py
```

## 页面能做什么

* **磁盘占用**：主库、`-wal`、`-shm`、`-journal`、临时文件分别列字节数，以及合计；并显示
  `page_count × page_size`、`freelist_count`、`journal_mode`、`auto_vacuum`、行数与最大 id。
* **发起瘦身**：可选 `INCREMENTAL` / `FULL` / `NONE` 的新库布局；可勾选「换库前暂停」。
* **暂停 / 继续**：暂停发生在**新库已备好、尚未换库**的时刻。暂停期间查询与追加照常走旧库；
  只有真正「继续」后的补增量 + 换库阶段会有一次毫秒级写入停顿。
* **仅合并 WAL**：不重建库，只是 checkpoint + 截断 WAL（用于 WAL 比库里数据还大的情况）。
* **日志查询 / 追加**：按级别、全文（message/request_id/source）过滤；表单追加带 request_id 去重。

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
* **不丢**：写入只经单一 writer 线程，HTTP 返回 2xx 表示已 `COMMIT`（`synchronous=FULL`）。
  catch-up 先停写、再拷、再原子 rename；停写是把 writer 线程停在队列上，排队的追加只是等待，不会失败。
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

## 实测

```
$ python3 -m unittest discover -s tests -v
Ran 13 tests ... OK
```

覆盖：幂等追加、批量中部分重复、统计文件、WAL checkpoint 收缩、瘦身后空闲页归零与文件变小、
暂停期间查询+追加、id/自增序列跨换库连续、崩溃在 snapshot 后 / catch-up 后 / rename 后、
注入失败后重试、8 写线程 × 400 条 + 4 读线程跨换库（3200 条确认写入，0 丢失 0 重复）。

真实进程级中断（`SIGKILL` 等价）用 `LOGOPS_FAULT_AT=<phase>` 启动服务复现：进程以 42 退出，
重启后状态如下：

| 注入点 | 重启后 phase | 处理 | 结果 |
| --- | --- | --- | --- |
| `after_snapshot` | `interrupted` | 期间追加 1 条，点继续 | `done`，801 行，空闲页 0 |
| `after_rename` | `verify`（finish_only） | 点开始 | `done`，800 行，0 空闲页 |

样例库瘦身实测：`3,051,520 B → 438,272 B`（约 2.9 MiB → 428 KiB），`freelist_count` 635 → 0，
`auto_vacuum` 0 → 2，`journal_mode` 保持 `wal`；换库停写约 1–30 ms（取决于并发写入量）。

## 接口

```
POST /api/logs                     {"records":[{"request_id":"r-1","level":"INFO","message":"..."}]}
GET  /api/logs?q=&level=&limit=&offset=&request_id=
GET  /api/stats
GET  /api/slim
POST /api/slim                     {"auto_vacuum":"INCREMENTAL","pause_before_swap":false,"resume":true}
POST /api/slim/pause | /api/slim/continue
POST /api/wal/checkpoint
GET  /healthz
```

## 已知限制 / 待补

* **单实例**：换库逻辑假设只有一个属主进程。不要给 compose 服务扩到 >1 副本；
  若需多副本，应改为「外部编排 + 只读副本重建」，而不是就地 rename。
* **catch-up 是行级拷贝**：补增量时间与「快照后新写入量」成正比。日志写入极快时，
  停写窗口会变长；生产上可改为「两次快照 + 短 catch-up」或直接短暂停写做 `VACUUM`。
* **旧库删除后无法回滚**：rename 成功后旧文件立即删除。若要保留回滚点，可加 `--keep-old`
  把旧文件改名保留 N 天（当前未做）。
* **暂停只在换库前**：`snapshot` 阶段不接受暂停（它本来就不阻塞读写，且中断会产生半成品）。
* **磁盘余量**：重建期间新旧两个文件同时存在，需要约 2× 库大小 + WAL 的空间，未做预检查。
* **认证**：运维页无登录，默认只适合内网/反代后使用；上线前应加鉴权。
* **未在真实 Docker 里跑**：当前环境没有 Docker，`Dockerfile` / compose 只做了静态校验；
  发布前请在目标机 `docker compose up --build` 跑一遍上面的两个故障注入场景。
