# artrepo —— 基于 WAL / 不可变索引段 / 包文件目录的构件仓 API

一套**零外部数据库、仅依赖 Python 3.10+ 标准库**的构件制品仓服务，面向内网构建机
离线拉取场景。支持单事务批量发布/撤回、精确版本依赖闭包校验、当前版次只读快照与
传递依赖解析、快照隔离下的并发提交与段压实回收，以及对多类可重复异常样本的确定性
恢复。服务可直接用 Docker Compose 启动。

---

## 1. 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| 写前日志（WAL） | `wal/wal.log`：每事务一帧的二进制帧（magic + 长度 + 序号 + JSON 信封 + CRC32），包体先落盘并 fsync，随后 WAL 帧单次追加并 fsync 作为提交点（`artrepo/wal.py`） |
| 不可变索引段 | `index/active.idx`（追加 JSONL）、滚动封存的 `index/seg-NNNNNN.idx`、压实产物 `index/seg-base-<rev>-<nonce>.idx`；段只追加/原子替换，压实后旧段删除（`artrepo/storage.py`） |
| 包文件目录 | `packages/<sha256 前2位>/<sha256>` 内容寻址；`packages/tmp/` 暂存后原子 rename（`PackageStore`） |
| 不用外部数据库 | 全部状态在本地文件 + 内存物化；`fcntl.flock` 保证单进程/单 CLI 互斥 |
| 单事务批量发布或撤回 | `POST /api/v1/transactions`，一个请求含 `publishes[]` 与 `withdraws[]`，全局写锁串行化 |
| 发布项含包名/版本/精确依赖列表/包正文 | `name`、`version`、`dependencies:[{name,version}]`（精确坐标，无版本范围）、`body_base64`；服务端计算并校验 SHA-256 |
| 提交后所有有效包依赖都在有效集合内 | 提交前对“批次后的有效集合”做完整闭包校验；恢复重放时执行同一校验器 |
| 缺依赖 / 撤回仍被依赖的包 → 整批拒绝、不升版次 | 任一违例返回 `422 DEPENDENCY_CLOSURE_VIOLATION`（含 missing/required_by），不写任何帧、`revision` 不变 |
| 构建机创建当前版次只读快照 | `POST /api/v1/snapshots` 生成 `snap-<rev>-<nonce>`；新格式 `artrepo-snapshot/2` 只存**相对共享锚点层的增量**（`snapshots/<id>/snapshot.json`），未变包只在共享不可变层 `snapshots/.layers/layer-<rev>-<nonce>.idx` 存一份；API 响应与 `GET .../catalog` 仍返回该版次**完整 manifest**（按需物化，接口不变） |
| 增量快照不随未变包数增长 | 每个新快照落盘与驻留只含变更坐标（2000 包 + 64 次单包增撤各留 1 快照：元数据 1.68 MiB ≤ 8 MiB、RSS 增量 1.85 MiB ≤ 48 MiB；64 次建快照 + 8 路 200 次跨快照解析 0.6 s ≤ 6 s，见 `scripts/bench_snapshots.py`） |
| 解析完整传递依赖并下载正文 | `GET /api/v1/snapshots/{id}/resolve?name=&version=` 经 `OverlayGraph`（共享层 + 极小 overlay）做依赖优先闭包，**不再每次重解析整份清单**；`.../packages/<name>/<version>/body` 下载字节 |
| 旧卷快照兼容 | 原 `artrepo-snapshot/1` 全量 `manifest.json` 快照照常加载、解析、钉住 blob、经压实/重启/恢复后可读；新快照为 v2 增量格式 |
| 快照打开期间并发发布/撤回/压实照常，快照仍读原版次 | 快照读路径只依赖自身增量文档 + 共享锚点层 + 内容寻址 blob；GC 引用集 = 当前有效包 ∪ 所有打开快照解析出的 SHA；多线程 HTTP + `RLock`，压测中并发事务与反复压实并行、快照读取零违例 |
| 两快照间上新又撤下、两端快照均不可见的记录随压实清掉 | 增量按“锚点目录 → 当前目录”的端点差计算，中间短命坐标不进入任何快照层/增量；压实重写仅含当前目录的 base、checkpoint WAL、按引用集 GC，记录与 blob 一并回收 |
| 打开快照仍可见的已撤包经压实、重启、恢复后照旧可解依赖取原字节；关快照再压实即回收 | 该包记录在快照锚点层或其 put 增量中，SHA 计入快照钉集；压实/恢复 GC 保留；重启由磁盘层+增量重建视图；`DELETE` 移除快照并剪枝无引用层，下一次压实回收独占 blob |
| 异常样本：交错未提交/乱序/半写截断帧/残缺包/压实临时段/**半写快照与坏锚点层** | `python -m artrepo.cli fixtures --out samples/anomaly-mix` 生成确定性样本（§6） |
| 恢复只保留提交完整且包校验通过的事务、有效版次的完好快照并清残件 | 魔数锚定扫描+重同步；CRC/截断/坏帧丢弃；未提交帧忽略；逐事务校验 blob；语义闭包重放；快照逐目录严格解析（v1 全量 / v2 增量+锚点层），半写 JSON、无文档目录、坏层与无引用层清除；只重写接受的帧 |
| 重复恢复后版次/快照解析/包字节一致 | 规范编码 + 确定性排序；同一根目录连续恢复的状态指纹与快照视图完全相同（验收 Phase A） |
| Docker Compose 启动 | `Dockerfile`（python:3.11-slim，无 pip 依赖）+ `docker-compose.yml`（命名卷、健康检查、端口可覆盖） |

---

## 2. 存储布局

```
<ARTREPO_DATA>/                     # 容器内默认 /data/repo（compose 命名卷 artrepo-data）
├── wal/
│   ├── wal.log                     # 追加式 WAL 帧；压实 checkpoint 后清空（base 已覆盖）
│   └── quarantine/wal.log.original*  # 异常恢复时隔离的原始混乱日志
├── index/
│   ├── active.idx                  # 当前追加中的 JSONL 索引段
│   ├── seg-000001.idx             # 封存的不可变事件段（恢复重建或滚动产生）
│   ├── seg-base-000027-3f012983.idx  # 压实后的不可变 base 段（当前目录物化）
│   └── *.tmp                       # 压实/重建临时段（恢复时清除）
├── packages/
│   ├── aa/<64位sha256>             # 内容寻址包正文（不可变）
│   ├── bb/...
│   └── tmp/stage-<hex>.part        # 暂存正文（提交时原子 rename）
├── snapshots/
│   ├── .layers/
│   │   └── layer-002000-3f012983.idx  # 共享全量目录锚点层（JSONL，多快照复用）
│   ├── snap-000002-115f8691/        # 新格式 v2 增量快照
│   │   └── snapshot.json            #   仅含相对锚点层的 put/delete 增量 + 锚点引用
│   └── snap-000001-abcd1234/        # 旧格式 v1 全量快照（旧卷兼容，照旧可读）
│       ├── manifest.json            #   该版次完整只读目录（坐标/依赖/sha/size）
│       └── meta.json
├── meta/
│   ├── state.json                  # {rev, tx_count, mode, base_segment}
│   └── repo.lock                   # flock 互斥锁
└── recovery/
    └── report.json                 # 最近一次恢复的确定性报告（含 invalid_snapshots）
```

### 快照分层与增量格式（v2）

- 首个 v2 快照（或增量变更数超过 256 的锚点轮换）在 `snapshots/.layers/` 写一个
  不可变**全量目录锚点层** `layer-<rev>-<nonce>.idx`（首行 `layer-meta`，其后每行一个
  `package` 记录，与索引 base 段同形）；同一锚点被之后所有小批增撤快照共享。
- 每个快照目录只写一个原子落盘的 `snapshot.json`：
  ```json
  {"fmt":"artrepo-snapshot/2","snapshot_id":"snap-002001-...","revision":2001,
   "anchor":{"layer":"layer-002000-....idx","revision":2000},
   "changes":[{"op":"put","record":{...}} , {"op":"delete","name":"x","version":"1.0.0"}]}
  ```
  增量由“锚点目录坐标集合 → 建快照时当前目录坐标集合”的**端点差**得到：未变包不出现；
  两快照之间上新又撤下、两端都不可见的坐标也不出现。
- 读路径用 `OverlayGraph`（锚点层 `dict[Coord,PackageRecord]` + 极小 overlay）做闭包，
  只访问闭包内记录，不解析全量清单；API 的 `manifest`/catalog 响应在读取时把视图
  **物化**成原 v1 完整清单形状，接口与响应字段不变。
- 关闭快照删除其目录；若某锚点层不再被任何打开快照引用，立即从内存与磁盘剪枝；
  包正文 blob 仍由下一次压实的钉感知 GC 回收。
- 旧卷中的 `artrepo-snapshot/1`（`manifest.json` 全量）被识别为 `storage:"full"`
  视图，行为与旧版完全一致。

### WAL 帧格式（小端）

```
MAGIC(8) = b"ARTWAL01" | total(u32) | seq(u64) | plen(u32) | payload(JSON) | CRC32(u32)
```

- 每个事务就是**一帧**（批次全部元数据 + 每个发布项的 `sha256/size`，不含包正文），
  单次 `write` + `fsync`，因此不存在“半事务帧”；样本中的多帧交错/分裂由扫描器重同步处理。
- CRC32 覆盖 CRC 字段之前的全部字节；扫描器在任何坏候选后用 `MAGIC` 重新锚定，
  因而坏帧/截断帧/垃圾字节不会遮蔽其后的完好帧。

### 版次与事务

- `revision` 从 0 开始，每个**成功提交**的事务 +1；被拒绝的批次不写盘、不增版次。
- 坐标 `(name, version)` 的一个有效代次不可变；活跃坐标重复发布返回 422
  `VERSION_ALREADY_EXISTS`。撤回后该坐标关闭，允许以新版本代次重新发布。
- 客户端可带 `tx_id`；相同 `tx_id` 重放返回原结果（幂等），内容指纹不一致返回 409。

### 快照与压实的并发协议

1. 创建快照时在引擎锁内取当前有效记录，选择最新共享锚点层计算端点增量；无锚点或增量
   过大时先原子写一个全量锚点层，再原子写小体积 `snapshot.json`，内存只登记
   `SnapshotView`（共享层图 + 增量 overlay）。
2. 快照所有读路径只依赖自身增量文档、共享锚点层与内容寻址 blob，**不依赖任何可变索引段、
   WAL 或引擎当前内存状态**；overlay/层不可变，解析无需持锁。
3. 压实（`POST /admin/compact`）在锁内：写 base 段（当前有效目录）→ 删除旧索引段 →
   checkpoint WAL（base 已物化到该版次，锁保证无并发提交）→ 以
   `当前有效 SHA ∪ 所有打开快照解析视图中的 SHA` 为引用集 GC blob 与暂存残件 →
   剪枝无引用快照锚点层。
4. 关闭快照（`DELETE`）仅删除快照目录并移除视图/钉；锚点层在无引用时剪枝，其独占的
   旧记录与包字节由**下一次压实**回收。下载进行中即使 blob 被 unlink，POSIX 下已打开的
   inode 仍可读完整。
5. 恢复时逐快照严格校验：v1 需可解析且记录合法；v2 需文档合法、锚点层可读且版次一致、
   增量可应用。任何半写/截断/结构损坏的快照目录、无文档目录、损坏或无引用的锚点层一律
   清除并计入 `removed_files`/`invalid_snapshots`；完好快照文件原样保留，故重复恢复后
   快照解析与字节不变。

### 恢复协议（base + WAL）

- 有有效 `seg-base-*.idx` 时以最新 base 的目录为起点，只重放 `rev > base_rev` 的 WAL 帧
  （覆盖“base 已落盘、WAL 尚未截断”崩溃窗口的重复帧）。
- 无 base（异常样本场景）时从空状态按 `(rev, offset)` 确定性排序重放全部提交帧。
- 每帧先校验全部包 blob，再走与提交相同的 `state.plan` 闭包校验；任一不过则该事务
  丢弃并记录原因，不进入规范 WAL。
- 恢复后 WAL 重写为仅含接受帧的规范字节（排序键 JSON + 顺序 seq），索引确定性重建，
  临时段/暂存/无引用 blob 清除，原始混乱 WAL 隔离到 `wal/quarantine/`。
- 快照卷同样修复：完好的 v1/v2 快照保留并参与钉感知 GC；半写快照、无文档目录、
  损坏/孤立锚点层清除（报告 `invalid_snapshots` 与 `removed_files` 可查）。

---

## 3. 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build -d          # 构建并后台启动
docker compose ps                     # 健康检查
curl -s http://127.0.0.1:8080/healthz
docker compose logs -f artifact-repo
docker compose down                   # 停止（命名卷保留数据）
docker compose down -v                # 连同数据卷删除
```

宿主端口可用 `ARTREPO_PORT=18080 docker compose up --build -d` 覆盖。
数据持久化在命名卷 `artrepo-data`（容器内 `/data/repo`）。

### 直接用 Python 运行（仅标准库，Python 3.10+）

```bash
python3 -m artrepo.cli serve --host 0.0.0.0 --port 8080 --data-dir ./data/repo
# 或环境变量：ARTREPO_DATA=/data/repo ARTREPO_PORT=8080 python3 -m artrepo.cli serve
```

### 生成并恢复异常样本

```bash
python3 -m artrepo.cli fixtures --out ./samples/anomaly-mix   # 生成确定性样本
python3 -m artrepo.cli recover --data-dir ./samples/anomaly-mix --json
```

### 测试与验收

```bash
bash scripts/check.sh                 # 18 个 unittest + 115 项端到端验收
python3 -m unittest discover -s tests # 仅单元测试
python3 scripts/acceptance.py         # 仅端到端（自动起真实 HTTP 子进程）
python3 scripts/bench_snapshots.py    # 2000 包/64 快照/200 并发解析 SLO 基线
```

`scripts/bench_snapshots.py` 按任务阈值断言：元数据（不含包正文与隔离日志）≤ 8 MiB、
快照阶段 RSS 增量 ≤ 48 MiB、64 次建快照 + 8 路 200 次跨快照解析合计 ≤ 6 s；
默认每批 200 包提交以加快慢速 fsync 环境，`--seed-batch 1` 可切换为每包一事务。
本机实测（Python 3.11，标准库）：元数据约 1.7 MiB、RSS 增量约 1.9 MiB、
规格窗口约 0.6 s（含 128 次增撤事务的整轮约 2.3 s）；HTTP 子进程端到端窗口约 3.7 s。

---

## 4. HTTP API

基础路径 `/api/v1`，请求/响应均为 JSON；包正文以 base64 放在发布项 `body_base64`。
所有写操作返回统一错误体：

```json
{ "ok": false, "error": { "code": "DEPENDENCY_CLOSURE_VIOLATION", "message": "...",
  "details": { "missing": [ {"name":"ghost","version":"9.9.9",
                             "required_by":[{"name":"badapp","version":"1.0.0"}]} ] } } }
```

状态码：`200/201` 成功；`400` 请求格式错误；`404` 坐标/快照/路由不存在；
`409` tx_id 冲突；`413` 报文过大；`422` 批次语义拒绝（含全部校验违例）；`500` 存储异常。

### 4.1 健康与目录

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | `{status,revision,package_count,snapshot_count,version}` |
| GET | `/api/v1/state` | 同健康摘要 |
| GET | `/api/v1/catalog` | 当前版次全部有效包元数据（含依赖、sha256、size） |
| GET | `/api/v1/resolve?name=&version=` | 当前版次下某包的完整传递依赖闭包（结构同快照 resolve） |
| GET | `/api/v1/packages/{name}/{version}` | 当前有效包元数据 |
| GET | `/api/v1/packages/{name}/{version}/body` | 下载当前版次包正文（`application/octet-stream`，响应头含 `X-Package-Sha256`、`ETag`） |

### 4.2 事务：批量发布 / 撤回（原子）

`POST /api/v1/transactions`

```bash
curl -s -X POST http://127.0.0.1:8080/api/v1/transactions \
  -H 'Content-Type: application/json' \
  -d @- <<'JSON'
{
  "tx_id": "release-20261210-01",
  "publishes": [
    {
      "name": "base", "version": "1.0.0",
      "dependencies": [],
      "body_base64": "QkFTRS1CQVlURVM="
    },
    {
      "name": "app", "version": "1.0.0",
      "dependencies": [ {"name": "base", "version": "1.0.0"} ],
      "body_base64": "QVBQLUJZWVRFUw==",
      "sha256": "可选；提供时服务端核对，不符整批拒绝"
    }
  ],
  "withdraws": [ {"name": "oldapp", "version": "0.9.0"} ]
}
JSON
```

成功（`201`）：

```json
{ "ok": true, "idempotent": false, "txid": "release-20261210-01", "revision": 3,
  "publishes": [ {"name":"base","version":"1.0.0","sha256":"...","size":9,"dependencies":[]} ],
  "withdraws": [ {"name":"oldapp","version":"0.9.0"} ],
  "package_count": 4 }
```

拒绝示例（缺依赖，`422`，版次不变）：

```json
{ "ok": false, "error": { "code": "BATCH_REJECTED",
  "message": "batch would leave the valid set with unmet exact dependencies ...",
  "details": { "code": "DEPENDENCY_CLOSURE_VIOLATION",
    "missing": [ {"name":"ghost","version":"9.9.9",
                  "required_by":[{"name":"badapp","version":"1.0.0"}]} ],
    "withdraw_related": [] } } }
```

> 坐标字符集：`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`（可直接用于 URL 路径）。
> 单包正文上限 256 MiB，整请求上限 512 MiB（`artrepo/model.py` 常量可调）。

### 4.3 只读快照（构建机）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/snapshots` | 在**当前版次**创建只读快照，可选 `{"label":"ci-build-123"}`；返回 `snapshot_id`、`revision`、完整 `manifest` |
| GET  | `/api/v1/snapshots` | 列出未关闭快照 |
| GET  | `/api/v1/snapshots/{sid}` | 快照描述 |
| GET  | `/api/v1/snapshots/{sid}/catalog` | 该版次完整固定目录 |
| GET  | `/api/v1/snapshots/{sid}/resolve?name=app&version=1.0.0` | 完整传递闭包；`order` 为依赖优先序，`packages` 含全部元数据 |
| GET  | `/api/v1/snapshots/{sid}/resolve/{name}/{version}` | 同上的路径参数形式 |
| GET  | `/api/v1/snapshots/{sid}/packages/{name}/{version}` | 快照内某包元数据 |
| GET  | `/api/v1/snapshots/{sid}/packages/{name}/{version}/body` | 下载快照版次包字节（快照关闭前由 GC 钉住） |
| DELETE | `/api/v1/snapshots/{sid}` | 关闭快照、移除清单与钉 |

构建机典型流程：

```bash
SID=$(curl -s -X POST localhost:8080/api/v1/snapshots -d '{"label":"ci"}' \
      -H 'Content-Type: application/json' | python3 -c 'import sys,json;print(json.load(sys.stdin)["snapshot_id"])')

# 解析完整传递依赖
curl -s "localhost:8080/api/v1/snapshots/$SID/resolve?name=app&version=1.0.0" | python3 -m json.tool

# 按闭包逐个下载（坐标与 sha256 来自 resolve 响应）
for c in $(curl -s "localhost:8080/api/v1/snapshots/$SID/resolve?name=app&version=1.0.0" \
            | python3 -c 'import sys,json;[print(p["name"],p["version"]) for p in json.load(sys.stdin)["packages"]]'); do
  set -- $c
  curl -f -o "$1-$2.pkg" "localhost:8080/api/v1/snapshots/$SID/packages/$1/$2/body"
done

curl -s -X DELETE "localhost:8080/api/v1/snapshots/$SID"   # 构建结束关闭
```

### 4.4 运维 / 管理

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET  | `/api/v1/admin/storage` | WAL 帧/异常数、索引段清单、全部 blob 及当前引用/快照钉状态、快照列表 |
| POST | `/api/v1/admin/compact` | 段压实 + WAL checkpoint + 钉感知 GC；返回段删除清单、GC 删除 blob 与回收字节 |
| POST | `/api/v1/admin/recover` | 对在线数据根执行一次恢复/修复并热重载（启动时也会自动执行） |

`POST /admin/compact` 响应节选：

```json
{ "ok": true, "revision": 43, "open_snapshots": 0, "wal_checkpointed": true,
  "index": { "segment": "seg-base-000043-3f012983.idx", "records": 8,
             "removed_segments": ["active.idx", "seg-base-000002-xxxx.idx"] },
  "gc": { "kept_blobs": 7,
          "removed_blobs": [ {"sha256":"...","size":123,"path":"packages/ee/<sha>"} ],
          "bytes_reclaimed": 4096 } }
```

---

## 5. 异常样本内容（确定性、可重复）

`artrepo/fixtures.py` 用固定字节生成 `samples/anomaly-mix/`（也可用 CLI 重新生成到任意目录）：

- **乱序提交帧**：T1..T6 的帧在 `wal.log` 中按 T3,U1,T1,坏CRC,T5,交错对,T2,T6,半帧,T4,U2,尾截断 拼接，
  每帧携带正确 `rev`，恢复按 revision 排序重放；
- **多事务交错未提交**：`committed:false` 的 ghost 帧、`begin` 帧，以及把两个帧在固定头部
  第 20 字节处拆开互相穿插的字节块；
- **乱序/坏帧**：翻转载荷字节造成的 CRC 失败帧、流中半帧、尾部 40 字节截断帧、无魔数垃圾；
- **残缺包**：T5（`broken@1.0.0`）提交帧记录的 SHA 对应文件被写成损坏字节 → 校验失败，
  T6（`downstream@1.0.0` 依赖 broken）随之闭包失败被拒；
- **压实残件**：`index/seg-000009.idx.tmp`、`index/compact-000003.tmp`、
  `packages/tmp/stage-leftover-*.part`、未引用的 ghost/orphan blob、`meta/state.json` 伪 rev=99。
- **快照异常盘面**：一个完好的旧版 v1 全量快照 `snap-000004-legacy01/`、一个完好的
  v2 增量快照 `snap-000004-v2good02/` 与其共享层 `.layers/layer-000004-a1b2c3d4.idx`；
  一个半写截断的 v2 快照 `snap-000005-halfwrite/`、一个只剩 `.tmp` 残件的目录
  `snap-000006-tmponly/`、一个引用损坏锚点层的 `snap-000007-badsnap/` 与坏层
  `layer-000007-badlayer.idx`。

恢复后的确定结果：版次 **4**，有效集合 `{base@1.0.0, util@1.0.0, app@1.0.0, tool@2.0.0}`，
`app` 的闭包为 `base → util → app`；保留 4 个好 blob，删除 4 个坏/孤儿/被拒 blob 与全部残件
（含 3 个损坏快照目录与 1 个坏层）；两个完好快照（v1/v2）保留且解析出的闭包与字节不变；
原始 WAL 隔离；再次恢复零异常且状态指纹不变。

```bash
# 直接对随仓样本的副本演练（不要在 pristine 样本上反复恢复，用 fixtures 重新生成）
cp -r samples/anomaly-mix /tmp/sample-copy
python3 -m artrepo.cli recover --data-dir /tmp/sample-copy --json | python3 -m json.tool
```

---

## 6. 代码结构

```
artrepo/
  model.py       # 坐标/依赖/记录模型、base64 解析、闭包 DFS、错误类型
  wal.py         # 帧编解码、魔数锚定扫描/重同步、追加器
  state.py       # RepoState、整批原子规划与应用、信封转换、指纹
  storage.py     # 路径/flock、内容寻址包仓、JSONL 索引段与压实、旧版快照存储、GC
  snapshots.py   # v2 增量快照：共享锚点层 LayerStore、OverlayGraph、SnapshotView、
                 #   端点差计算、磁盘扫描与半写/残件清除（v1 全量清单兼容）
  recovery.py    # base+WAL 恢复、校验/重放/规范化/快照修复/清理/报告
  fixtures.py    # 确定性异常样本生成器（含快照异常盘面）
  engine.py      # 线程安全门面：提交、增量快照、解析、下载、压实、恢复、统计
  api.py         # ThreadingHTTPServer 路由与 JSON/字节响应
  cli.py         # serve / recover / fixtures / version
scripts/
  acceptance.py  # 115 项端到端验收（恢复重复一致性 + 快照异常 + 真实 HTTP 并发/隔离/GC/重启）
  bench_snapshots.py  # 2000 包/64 快照/200 并发解析 SLO 基准（元数据/内存/耗时阈值）
  check.sh       # 单元测试 + 验收一键执行
tests/          # 18 个 unittest（WAL、状态规划、恢复、引擎生命周期/并发、增量快照/旧卷兼容/快照异常）
samples/
  anomaly-mix/  # 随仓的 pristine 异常样本（用 CLI 可重新生成）
Dockerfile  docker-compose.yml  .dockerignore  .gitignore
```

## 7. 验证记录

- `python3 -m unittest discover -s tests`：**18 tests OK**（新增 `tests/test_snapshots.py`
  覆盖增量落盘体积、端点差回收、钉住包跨压实/重启/恢复、v1 旧卷兼容、并发压力、
  半写快照恢复重复一致性）。
- `python3 scripts/acceptance.py`：**115 checks, 0 failures**，连续多次运行稳定；
  覆盖 Phase A 恢复可重复性、v1/v2 快照异常盘面修复与快照读数稳定，以及 Phase B 真实
  子进程 HTTP 全流程（含 4 线程 × 10 事务并发、压实线程 20+ 次并行压实、增量快照隔离、
  钉感知 GC、关闭后锚点层/字节回收、重启持久化、在线恢复、当前版次 resolve 与路由）。
- `python3 scripts/bench_snapshots.py --packages 2000 --cycles 64 --resolves 200 --threads 8`
  （`--seed-batch 1` 为每包一事务的忠实形态）：元数据约 **1.7 MiB**（≤ 8）、快照阶段
  RSS 增量约 **1.9 MiB**（≤ 48）、64 次建快照 + 200 次 8 路解析窗口约 **0.6 s**（≤ 6）；
  8 路 HTTP 子进程端到端窗口约 **3.7 s**；2000 深依赖链（100 次全链 2000 节点闭包）
  引擎窗口约 2.1 s。
- 容器入口 `python -m artrepo.cli serve` 在本机以环境变量方式验证健康检查与全 API 流程；
  本环境无 Docker 守护进程，未实际执行 `docker compose build`，但 Dockerfile 不依赖任何
  第三方包（新增 `artrepo/snapshots.py` 随 `COPY artrepo` 自动入镜像），Compose 文件仅使用标准语法。

## 8. 运维备注

- 单实例部署：`flock` 保证同一数据根只有一个服务进程；CLI `recover` 与运行中的服务
  互斥，在线修复请用 `POST /api/v1/admin/recover`（复用服务锁）。
- 备份只需停服后复制整个数据根；WAL + base 段 + 内容寻址 blob + 快照清单构成全部状态。
- 包正文按 SHA-256 内容寻址且不可变；GC 只删除“当前有效集与未关闭快照”都不引用的 blob。
- 日志输出到容器 stderr（每行一个请求），可由 `docker compose logs` 采集。
