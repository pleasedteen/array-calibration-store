# HydroCal — 水听器标定本地存储服务

纯 Python 标准库实现、可独立启动的本地标定存储服务，供独立运行的
**采集程序**与**分析程序**共同使用。单进程多线程，默认只绑定本机回环地址，
无需任何第三方依赖（Python ≥ 3.10）。

## 1. 启动方式

```bash
# 方式一：模块方式
python3 -m hydrocal --data-dir /var/lib/hydrocal --host 127.0.0.1 --port 8721

# 方式二：隔离模式直接运行入口脚本（-I 不加载环境变量路径，更安全）
python3 -I /opt/hydrocal/hydrocal/__main__.py --data-dir /var/lib/hydrocal --port 8721
```

`--port 0` 表示自动分配端口，服务启动后首行输出
`HYDROCAL_LISTEN 127.0.0.1 <实际端口>`，便于脚本采集。
同一数据目录同时只能被一个服务进程打开（`flock` 互斥）。
正常关闭：`POST /shutdown`，或发 `SIGTERM`。

## 2. 接口说明

所有接口仅监听 `127.0.0.1`。除读块响应体外，请求/响应均为 UTF-8 JSON。

### 2.1 当前版与凭据

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/health` | 健康检查 |
| GET | `/v1/current` | 返回当前版 `{epoch, token, blocks}`，`token` 即当前版凭据 |
| GET | `/v1/stats` | 段数、留版列表、逻辑大小等运行统计 |
| GET | `/v1/snapshots` | 列出全部留版 |

### 2.2 采集程序：成批改写 / 撤下

`POST /v1/batches`，**整批原子生效**，请求头携带
`X-Expected-Token: <采集程序开始本次工作时读到的凭据>`。

请求 `Content-Type: application/hydrocal-batch`，体为自定帧：

```
[4 字节大端 JSON 头长度 N][N 字节 JSON 头][各 put 块原始字节顺序拼接]
```

JSON 头示例：

```json
{"items": [
  {"channel": 3, "op": "put", "length": 8192, "sha256": "<十六进制>"},
  {"channel": 4, "op": "delete"}
]}
```

- 每块恰好 8192 字节；`op=delete` 表示撤下该通道标定块，不携带字节。
- 成功返回新凭据：`200 {"status":"committed","epoch":...,"token":...,"blocks":N}`。
- 凭据与当前版不符（当前版在工作期间发生过任何批改/恢复，**即使内容恢复得
  完全相同**）：`409`，整批拒绝，不落任何数据。
- 任一项非法（通道越界、块大小不符、批次内通道重复等）：`400`，整批拒绝。

### 2.3 分析程序：读原始字节 / 确认无块

```
GET /v1/channels/<通道号>/block?view=current
GET /v1/channels/<通道号>/block?view=snapshot:<留版名>
```

- 有块：`200`，响应体即原始 8192 字节；响应头带
  `X-Epoch`、`X-Token`、`X-Block-Sha256`（服务端读时强制校验哈希）。
- 无块：`404` JSON，客户端据此确认该通道没有标定块。
- 当前版整轮一致性：当前版读取可附加 `&epoch=<开始读取时的 epoch>`，
  读取期间当前版若发生批改/恢复，统一返回 `409`，客户端整轮重试即可保证
  一整套结果全部属于同一版本。留版不可变，无需该参数。

### 2.4 留版与恢复

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/snapshots` | 体 `{"name":"<留版名>"}`，给当前整套标定命名留版（201） |
| POST | `/v1/snapshots/<名>/restore` | 恢复该留版为当前标定，**颁发全新 epoch 与凭据** |

留版一经创建永久不可变：后续批改、恢复、整理、重启都不会改变按原名读出的
内容。重名留版返回 `409`；恢复不存在的留版返回 `404`。

### 2.5 后台整理

`POST /v1/compact`，体 `{"wait": true|false}`。整理只回收当前版与全部留版
都不再引用的段（死段移入 `trash/` 一代后再清理），不搬运任何活数据。
整理期间留版查询不被阻塞，新批改只需短暂排队即可拿到成功回执。

### 2.6 Python 客户端

`hydrocal/client.py` 封装了上述全部接口，采集/分析程序可直接 import：

```python
from hydrocal.client import HydroCalClient

c = HydroCalClient("http://127.0.0.1:8721")
token = c.current()["token"]
c.commit_batch(token, [(3, blob8k), (4, None)])      # 替换 + 撤下，整批原子
c.create_snapshot("exp-2026-12-v1")                  # 留版
data, meta = c.read_block(3)                          # 当前版原始字节
data, meta = c.read_block(3, snapshot="exp-2026-12-v1")
none_or_data = c.read_block_or_none(4)               # 无块返回 None
whole = c.coherent_sweep(list(range(64)))             # 整轮一致读取，409 自动重试
c.restore_snapshot("exp-2026-12-v1")                  # 恢复并取得新凭据
```

## 3. 存储设计与保证的对应关系

```
<data-dir>/
  current/<epoch>.manifest.json   每次提交一个不可变全量 manifest
  snapshot/<name>.snapshot.json   留版（不可变，引用与当前版相同的块定位）
  segment/<uuid>.seg              一次批改写一个段，顺序追加块，单次 fsync
  trash/<generation>/             整理判死的段，两代延迟清理
  compact.log                     整理代际标记
  LOCK                            进程互斥锁
```

1. **整批原子生效**：段先写满并 `fsync`；随后 manifest 以
   临时文件 + `fsync` + `rename` + 目录 `fsync` 原子发布。发布前崩溃 →
   重启后该批整批缺席（孤儿段被回收）；发布后崩溃 → 整批在场且可读。
   客户端收到回执的操作必然已完成发布，异常退出后仍然有效。
2. **批改凭据（乐观并发）**：每次批改/恢复都生成全新随机 `token` 与
   单调 `epoch`。提交时比对凭据，不符即 `409` 整批拒绝；恢复即使内容
   完全相同也换发新凭据，旧凭据必然失效。
3. **留版一致性**：留版与当前版都是不可变快照对象，提交路径持锁整体切换
   引用，读路径无锁；分析程序要么读到旧视图要么读到新视图，不可能混版。
4. **留版永久不可变**：留版文件只写一次，块所在段只要被任一留版引用就
   永远不会被整理回收。
5. **冷启动快**：启动只重放 manifest/snapshot 元数据并校验引用集合，
   不扫描全部块内容；实测该负载下启动到收齐 128 个通道查询约 0.12 s
   （预算 2 s）。
6. **空间可控**：块内容寻址（SHA-256），整理回收所有无引用段。
   题目负载（192 批改 + 12 留版 + 恢复）整理后逻辑大小约 9 MiB
   （上限 104 MiB）。
7. **读完整性**：每次读块都重新计算 SHA-256 并与 manifest 记录比对，
   字节损坏会显式报错而不是静默返回。

## 4. 自带数据回放（验收命令）

```bash
cd /opt/hydrocal        # 即本目录
python3 -I replay.py
```

回放使用确定性生成、不可压缩的 8 KiB 块，在 64 通道上连续批改 192 次、
每 16 次留一版（共 12 版）、撤下通道、恢复留版、并发整轮读取、后台整理、
正常关闭重启，然后第二轮在整理期间 `SIGKILL` 服务并就地重启，验证
冷启动时限与「整批出席 / 整批缺席」的崩溃原子性。80 秒内输出
**36 项检查全部 PASS** 的两轮对照结果（实测约 11 秒）：

- 第一轮：正常关闭轮；
- 第二轮：异常退出轮（含 `after_segment` / `after_manifest` 两个崩溃注入点，
  由环境变量 `HYDROCAL_CRASH_HOOK` 控制，生产环境不设置即永不触发）。

工作目录默认 `/tmp/hydrocal-replay`，可用 `--workdir` 修改；
服务进程日志写在该目录下 `*.log`。

## 5. 测试

```bash
python3 -I tests/test_store.py     # 引擎并发/边界/持久化单测（10 项）
```

## 6. 目录清单

```
hydrocal/
  __init__.py     公共异常与类型导出
  __main__.py     命令行入口
  store.py        存储引擎（manifest / 段 / 整理 / 崩溃恢复）
  server.py       HTTP 接口层（标准库 ThreadingHTTPServer）
  client.py       可选 Python 客户端
  backup.py       全备归档、离线事件补取、任意回执点恢复与 CLI
tests/
  test_store.py   单元测试
  test_http.py    HTTP 接口测试
replay.py         192 批改通用验收回放（两轮对照，自带数据）
backup_replay.py  标定库异地备份题目专用验收回放（两轮对照，自带数据）
```

## 7. 异地备份 / 离线补档 / 任意回执点恢复

`backup.py` 在 HydroCal 之上增加了不参与 segment 整理的回执历史
（`<data-dir>/history/journal.log`，逐帧 fsync）。源服务需要以
`HYDROCAL_BACKUP_JOURNAL=1` 启动；普通 HydroCal 负载不设置该变量时
行为和空间统计保持不变。备份程序使用两个可移植归档：

- 全备目录：`manifest.json` + 按通道顺序拼接的 `blocks.bin`；
- 补档目录：`MANIFEST.json` + `events/<seq>.hbevent`，每个批改帧携带
  本批 8 个（或任意批次）原始块，留版/恢复/整理只携带事件元数据。

验收命令使用确定性、不可压缩数据，自动完成正常关闭重启与 SIGKILL 异常
重启两轮同负载对照：

```bash
python3 -I /workspace/hydrocal/backup_replay.py
# 可选：--workdir /tmp/hydrocal-backup-replay（默认值，启动时清空）
```

该命令的固定负载与断言为：

1. 全备包含 1024 个 8 KiB 块（`blocks.bin` 逻辑 8 MiB）；
2. 全备后只在同一组 8 个通道上批改 32 次，共 2 MiB 原始批改负载；
3. 第 8 批后留 `cal-v1`，第 18 批后留 `cal-v2`，第 26 批后整版恢复
   `cal-v1`；第 24 批和恢复后各执行一次整理；
4. 备份程序全备后退出，源端经历整理、最后一批回执后重启，再由备份程序
   一次 `catchup` 取齐 seq 2..38（32 批改 + 2 留版 + 1 恢复 + 2 整理标记）；
5. 补档目录全部文件逻辑大小约 2.09 MiB，断言 `<= 3 MiB`；
6. 仅用全备和补档，从空目录逐点物化并校验全部 33 个批改/恢复回执点；
7. 在整版恢复回执点启动真实 HydroCal 服务，HTTP 读回 1024 通道当前版和
   两个留版，再用恢复出的凭据提交一批新调校并读回；
8. 两轮分别验证正常 `rc=0` 重启与 SIGKILL `rc=-9` 后数据/凭据完整，
   总计 118 项检查，实测约 8–13 秒，脚本在超过 80 秒或任一检查失败时
   返回非零。

也可单独使用备份程序：

```bash
python3 -I /workspace/hydrocal/hydrocal/backup.py full \
  --source-url http://127.0.0.1:8721 --out /tmp/full-backup
python3 -I /workspace/hydrocal/hydrocal/backup.py catchup \
  --source-url http://127.0.0.1:8721 --full /tmp/full-backup \
  --out /tmp/supplemental
python3 -I /workspace/hydrocal/hydrocal/backup.py restore-point \
  --full /tmp/full-backup --supplemental /tmp/supplemental \
  --seq 31 --out /tmp/analysis-data
python3 -I /workspace/hydrocal/hydrocal/__main__.py --data-dir /tmp/analysis-data \
  --host 127.0.0.1 --port 0
```
